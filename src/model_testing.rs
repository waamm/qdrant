use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use clap::Parser;
use collection::profiling::interface::init_requests_profile_collector;
use common::flags::{FeatureFlags, init_feature_flags};
use common::mmap::MULTI_MMAP_SUPPORT_CHECK_RESULT;

#[derive(Parser, Debug)]
#[command(
    version,
    about = "Long-running soak test: random ops against a Collection, verified live against an in-memory model"
)]
struct Args {
    /// RNG seed — same seed reproduces the exact op sequence.
    #[clap(long, default_value_t = 0)]
    seed: u64,

    /// Number of randomized operations to apply.
    #[clap(long, default_value_t = 10_000, value_parser = clap::value_parser!(u64).range(1..))]
    op_num: u64,

    /// Number of shards in the test collection.
    #[clap(long, default_value_t = 3, value_parser = clap::value_parser!(u32).range(1..))]
    shard_count: u32,

    /// Size of the point ID space (ids are drawn uniformly from 0..id_pool).
    #[clap(long, default_value_t = 500, value_parser = clap::value_parser!(u64).range(1..))]
    id_pool: u64,

    /// Where to write the collection + snapshots data. Wiped at the start of each run;
    /// copy the directory out beforehand to preserve a previous run for post-mortem.
    #[clap(long, default_value = "./storage-model")]
    storage_path: PathBuf,

    /// Disable the segment optimizer entirely (sets `max_optimization_threads=0` in the
    /// fixture). Useful for isolating optimizer-race bugs: if a failure stops reproducing
    /// with this flag on, the bug depends on concurrent optimization.
    #[clap(long, default_value_t = false)]
    disable_optimizer: bool,

    /// Optimizer `max_segment_size` in KB. Smaller values produce more segments and more
    /// optimizer churn (more chances to trip races); larger values mimic production
    /// cadence. The fixture's default (10 KB) is well below production thresholds because
    /// the soak collection only holds a few MB total — at production defaults
    /// (~200 MB) the optimizer would never fire on this workload.
    #[clap(long, default_value_t = 10, value_parser = clap::value_parser!(u64).range(1..))]
    max_segment_size_kb: u64,

    /// Optimizer `indexing_threshold` in KB. Same rationale as `max_segment_size_kb`:
    /// scaled down from production (~20 MB) to fire on the soak's small workload.
    #[clap(long, default_value_t = 5, value_parser = clap::value_parser!(u64).range(1..))]
    indexing_threshold_kb: u64,

    /// Periodic flush worker interval in seconds. Lower values mean smaller unflushed-WAL
    /// windows (more production-realistic given the soak's high op rate); larger values
    /// stress the unflushed-WAL path and surface bugs like the `DeleteVectorName` replay
    /// issue where historical Upserts referencing a since-deleted vector name fail.
    #[clap(long, default_value_t = 5, value_parser = clap::value_parser!(u64).range(1..))]
    flush_interval_sec: u64,

    /// Per-iteration probability (0.0..=1.0) of restarting the collection mid-run:
    /// close + reopen + full model verification. Surfaces reload/WAL-replay bugs at the
    /// op where they're introduced rather than only at end-of-run. 0.0 (default) skips
    /// restarts entirely; small positive values (e.g. 0.005) are enough to expose the
    /// known engine bugs without dominating the run with restart overhead.
    #[clap(long, default_value_t = 0.0)]
    restart_probability: f64,
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    env_logger::init();
    init_feature_flags(FeatureFlags::default());
    let _ = MULTI_MMAP_SUPPORT_CHECK_RESULT.set(true);
    init_requests_profile_collector(tokio::runtime::Handle::current());
    let args = Args::parse();

    // Ctrl-C handler: first signal flags shutdown so the run loop exits cleanly between
    // ops; a second Ctrl-C falls through to the default handler and terminates. Wired
    // BEFORE the run starts so an early signal still gets caught.
    let shutdown = Arc::new(AtomicBool::new(false));
    {
        let s = shutdown.clone();
        ctrlc::set_handler(move || {
            if s.swap(true, Ordering::Relaxed) {
                eprintln!("\nmodel_testing: second Ctrl-C, terminating");
                std::process::exit(130);
            } else {
                eprintln!("\nmodel_testing: shutdown requested, draining current op...");
            }
        })
        .expect("failed to install ctrl-c handler");
    }

    if !(0.0..=1.0).contains(&args.restart_probability) {
        eprintln!(
            "model_testing: --restart-probability must be in [0.0, 1.0], got {}",
            args.restart_probability,
        );
        std::process::exit(2);
    }
    println!(
        "model_testing: seed={} op_num={} shard_count={} id_pool={} storage_path={} \
         disable_optimizer={} max_segment_size_kb={} indexing_threshold_kb={} \
         flush_interval_sec={} restart_probability={}",
        args.seed,
        args.op_num,
        args.shard_count,
        args.id_pool,
        args.storage_path.display(),
        args.disable_optimizer,
        args.max_segment_size_kb,
        args.indexing_threshold_kb,
        args.flush_interval_sec,
        args.restart_probability,
    );
    let start = Instant::now();
    collection::model_testing::run(
        args.seed,
        args.op_num as usize,
        args.shard_count,
        args.id_pool,
        &args.storage_path,
        args.disable_optimizer,
        args.max_segment_size_kb as usize,
        args.indexing_threshold_kb as usize,
        args.flush_interval_sec,
        args.restart_probability,
        shutdown,
    )
    .await;
    println!("model_testing: ok in {:.1?}", start.elapsed());
}
