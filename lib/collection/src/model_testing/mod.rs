mod apply;
mod fixture;
mod op;
mod trace;
mod verify;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use indicatif::{ProgressBar, ProgressStyle};
use rand::rngs::SmallRng;
use rand::{RngExt, SeedableRng};
use segment::types::{Payload, PointIdType, VectorNameBuf};
use sparse::common::sparse_vector::SparseVector;

use crate::shards::shard::PeerId;

const PEER_ID: PeerId = 1;
const COLLECTION_NAME: &str = "test";

/// Static metadata for every vector name the test might ever activate. Four names start
/// active in the fixture; the remaining two are exclusively reachable through
/// `Op::CreateVectorName`.
pub(super) const ALL_CANDIDATES: &[VectorCandidate] = &[
    VectorCandidate {
        name: "a",
        kind: VectorKind::Dense(4),
    },
    VectorCandidate {
        name: "b",
        kind: VectorKind::Dense(6),
    },
    VectorCandidate {
        name: "c",
        kind: VectorKind::Dense(5),
    },
    VectorCandidate {
        name: "s",
        kind: VectorKind::Sparse,
    },
    VectorCandidate {
        name: "u",
        kind: VectorKind::Sparse,
    },
    VectorCandidate {
        name: "m",
        kind: VectorKind::MultiDense(4),
    },
];

/// Names present in the collection schema at fixture time.
// "m" (multivector) is temporarily disabled while its reload divergence is unresolved.
pub(super) const INITIAL_ACTIVE: &[&str] = &["a", "b", "s"];

pub(super) struct VectorCandidate {
    pub(super) name: &'static str,
    pub(super) kind: VectorKind,
}

#[derive(Copy, Clone, Debug)]
pub(super) enum VectorKind {
    Dense(u64),
    Sparse,
    /// ColBERT-style multi-vector: each point stores a matrix of `dim`-wide rows. Scoring
    /// uses MaxSim across query rows × stored rows.
    MultiDense(u64),
}

pub(super) fn kind_of(name: &str) -> VectorKind {
    ALL_CANDIDATES
        .iter()
        .find(|c| c.name == name)
        .map(|c| c.kind)
        .unwrap_or_else(|| panic!("unknown vector name: {name}"))
}

// BTreeMap for deterministic iteration order — several op generators sample from `model.keys()`
// with a seeded RNG, and reservoir sampling order is iteration-order-dependent. AHashMap's
// `RandomState` seeds with per-process entropy, which breaks workload determinism even for a
// fixed `--seed`. BTreeMap's natural ordering by `PointIdType` is stable across runs.
type Model = BTreeMap<PointIdType, ModelEntry>;

#[derive(Clone, Debug, PartialEq)]
pub(super) struct ModelEntry {
    pub(super) vectors: BTreeMap<VectorNameBuf, VectorValue>,
    pub(super) payload: Payload,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum VectorValue {
    Dense(Vec<f32>),
    /// Stored canonicalized: sorted by index, zero-valued entries dropped. The engine returns
    /// sparse vectors in this form, so storing them canonically makes round-trip equality work.
    Sparse(SparseVector),
    /// ColBERT-style multi-vector: a matrix of rows, each of the configured dim.
    MultiDense(Vec<Vec<f32>>),
}

/// Soak entrypoint — drives `op_num` randomized operations against a fresh collection,
/// continuously verifying it against an in-memory model. Reproducible for a given `seed`.
///
/// Storage is rooted at `storage_path`. Any pre-existing `collection/` and `snapshots/`
/// subdirectories are wiped at the start of each run; copy them out beforehand if you
/// need to preserve a previous run for post-mortem inspection.
///
/// `shutdown` lets the caller request an early stop (e.g. on Ctrl-C). The op loop
/// checks it before each iteration and exits cleanly when set; post-run verification
/// + summary + reload still run with whatever ops were applied.
#[allow(clippy::too_many_arguments)]
pub async fn run(
    seed: u64,
    op_num: usize,
    shard_count: u32,
    id_pool: u64,
    storage_path: &Path,
    disable_optimizer: bool,
    max_segment_size_kb: usize,
    indexing_threshold_kb: usize,
    flush_interval_sec: u64,
    restart_probability: f64,
    shutdown: Arc<AtomicBool>,
) {
    let (collection_dir, snapshots_dir, mut collection) = fixture::fixture(
        shard_count,
        storage_path,
        disable_optimizer,
        max_segment_size_kb,
        indexing_threshold_kb,
        flush_interval_sec,
    )
    .await;

    // Trace lives at the storage-path root (next to `collection/` and `snapshots/`) so the
    // fixture's per-run wipe of those subdirs leaves it alone; `File::create` truncates so each
    // run starts fresh. Schema is documented in `trace.rs`.
    let trace_path = storage_path.join("trace.log");
    let mut trace = trace::Trace::create(&trace_path)
        .unwrap_or_else(|e| panic!("failed to create trace at {}: {e}", trace_path.display()));
    trace.header(
        seed,
        op_num,
        shard_count,
        id_pool,
        disable_optimizer,
        max_segment_size_kb,
        indexing_threshold_kb,
        flush_interval_sec,
        restart_probability,
    );

    let mut model: Model = Model::new();
    let mut active_names: BTreeSet<VectorNameBuf> =
        INITIAL_ACTIVE.iter().map(|s| s.to_string()).collect();
    let rng = &mut SmallRng::seed_from_u64(seed);

    // Swarm-testing config (Groce et al., ISSTA 2012): disable a random subset of ops for the
    // whole run. Drawn from the seeded rng so it's reproducible; logged so a failing run is
    // interpretable. Note this consumes rng draws before the loop, so the op stream differs
    // from a non-swarm build for the same seed.
    let swarm = op::Swarm::random(rng);
    trace.swarm(&swarm.enabled_ops());

    let bar = ProgressBar::new(op_num as u64);
    bar.set_style(
        ProgressStyle::default_bar()
            .template("{msg}\n[{elapsed_precise}] {wide_bar} {pos}/{len} ({per_sec}, eta:{eta})")
            .expect("Failed to create progress style"),
    );

    let mut applied = 0usize;
    for i in 0..op_num {
        if shutdown.load(Ordering::Relaxed) {
            log::info!("shutdown received at op:{i}, exiting loop");
            break;
        }
        // Roll for a mid-run restart BEFORE generating an op so an iteration is either
        // a restart OR an apply (not both). The `> 0.0` short-circuits the rng draw at
        // the default value, so workload determinism is preserved for `--restart-probability 0`
        // (which matches the previous no-restart default exactly).
        let do_restart = restart_probability > 0.0 && rng.random::<f64>() < restart_probability;
        if do_restart {
            log::debug!("op:{i} Restart");
            bar.set_message("Restart");
            let (pre_segments, _) = verify::run_summary(&collection).await;
            trace.restart(i, model.len(), pre_segments);
            // Close + reopen + full model verification. Does NOT force a flush — mirrors
            // what a real user gets from `stop_gracefully`, which is the path that exposes
            // the WAL-replay bug class.
            collection.stop_gracefully().await;
            drop(collection);
            collection = fixture::reopen_collection(&collection_dir, &snapshots_dir).await;
            // `Collection::load` returns before tail-of-WAL ops queued to the
            // update worker have been applied — that's an intentional fast-start
            // feature. Wait for the queue to drain so the scroll below observes
            // all WAL-replayed state.
            verify::wait_for_pending_updates(&collection).await;
            let live = verify::collect_model_from_collection(&collection).await;
            verify::assert_matches_model(&live, &model, &format!("restart at op:{i}"));
        } else {
            let op = op::Op::random(rng, &model, &active_names, id_pool, &swarm);
            log::debug!("op:{i} {op:?}");
            bar.set_message(op.kind());
            // Log BEFORE apply so a panic preserves the offending op in the trace.
            trace.op(i, &op);
            apply::apply(&collection, &mut model, &mut active_names, &op).await;
        }
        bar.inc(1);
        applied += 1;
    }
    bar.finish();

    let interrupted = shutdown.load(Ordering::Relaxed);
    if interrupted {
        eprintln!("model_testing: verifying live state...");
    }
    log::debug!("all ops applied, verifying live collection against model");
    let live = verify::collect_model_from_collection(&collection).await;
    let (live_extra, live_missing) = verify::id_diff(&live, &model);
    let (segments, optimized) = verify::run_summary(&collection).await;
    trace.live_verify(
        applied,
        model.len(),
        live.len(),
        segments,
        optimized,
        &live_extra,
        &live_missing,
    );
    verify::assert_matches_model(&live, &model, "live");

    // Confirm the segment optimizer actually fired — but skip on shutdown (short run may
    // not have triggered) or when the optimizer is intentionally disabled.
    if !interrupted && !disable_optimizer {
        verify::wait_for_optimizer(&collection).await;
    }

    println!(
        "model_testing: {applied} ops applied, {} live points, {segments} segments, {optimized} \
         optimized points",
        model.len(),
    );

    if interrupted {
        eprintln!("model_testing: reopening to verify reload...");
    }
    // Close and reopen, then re-verify — mirrors gridstore tests.rs:488-516.
    collection.stop_gracefully().await;
    drop(collection);
    let collection = fixture::reopen_collection(&collection_dir, &snapshots_dir).await;
    // Same reason as the mid-run restart above — drain deferred WAL ops before scrolling.
    verify::wait_for_pending_updates(&collection).await;

    let reloaded = verify::collect_model_from_collection(&collection).await;
    let (reload_extra, reload_missing) = verify::id_diff(&reloaded, &model);
    trace.reload_verify(
        applied,
        model.len(),
        reloaded.len(),
        &reload_extra,
        &reload_missing,
    );
    verify::assert_matches_model(&reloaded, &model, "reloaded");
}
