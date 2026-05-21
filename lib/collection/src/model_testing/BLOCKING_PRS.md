# Blocking PRs for the model-testing soak

The `model_testing` soak drives randomized ops against a real `Collection` and verifies it
against an in-memory model. It currently disables some ops and tolerates known failures
because the engine has open bugs the soak surfaced. This file tracks the engine PRs that
need to land before the soak can run **clean** (and before the worked-around ops can be
re-enabled).

Status legend: ⏳ open · ✅ merged · ❌ no PR yet (unresolved)

## Optimizer ON (default run mode)

| Bug surfaced by the soak | Op(s) affected | Required PR | Status |
|---|---|---|---|
| Proxy `deleted_mask` snapshotted before the holder write lock → scored/filtered search drops a live point (and ghosts a deleted one) | `Search` (exact+filter), `DeleteByFilter` | [#9116](https://github.com/qdrant/qdrant/pull/9116) | ⏳ |
| Proxy delete not durable across COW window → `count(filter)` over-reports; point live in two segments at once | `DeleteByFilter` | [#9056](https://github.com/qdrant/qdrant/pull/9056) | ⏳ |
| Optimizer merge vs `CreateVectorName(V)` race → "Cannot update from other segment because it is missing vector name V" | `CreateVectorName` (weight 0) | [#9053](https://github.com/qdrant/qdrant/pull/9053) **or** [#9110](https://github.com/qdrant/qdrant/pull/9110) (competing approaches — one suffices) | ⏳ |

## Optimizer OFF (and both modes)

| Bug surfaced by the soak | Op(s) affected | Required PR | Status |
|---|---|---|---|
| `delete_named_vector` WAL-replay point loss — historical Upserts referencing a since-deleted vector name fail replay and drop the whole point (symptom A) | `DeleteVectorName` (weight 0) | [#9111](https://github.com/qdrant/qdrant/pull/9111) (flush-before-mutate) **or** [#9112](https://github.com/qdrant/qdrant/pull/9112) (replay-time filtering) — competing approaches | ⏳ |
| `delete_named_vector` — flushed segments retain storage for the deleted vector name; on reload that data is exposed against a `CollectionParams` that no longer lists it (symptom B) | `DeleteVectorName` (weight 0) | ❌ none — needs a durable segment-level purge; not covered by #9111/#9112 alone | ❌ |
| Multi-dense (`m`) vectors diverge on reload — some matrix rows differ from the model after close+reopen, depends on flush frequency; fires with `--disable-optimizer` | all (any run with multi-dense) | ❌ none — mechanism not yet pinned (above the isolated storage layer) | ❌ |

## Supporting (not blockers)

| PR | What it is |
|---|---|
| [#9105](https://github.com/qdrant/qdrant/pull/9105) | Standalone WAL-replay reproducer for `delete_named_vector` (evidence for #9111/#9112) |
| [#9072](https://github.com/qdrant/qdrant/pull/9072) | The model-testing harness itself (this branch) |

## Re-enable checklist

Once the corresponding PRs land, flip these weights back on in `op/mod.rs` and re-run:

- [ ] `CreateVectorName` 0 → 1 — after #9053 **or** #9110
- [ ] `DeleteVectorName` 0 → 1 — after #9111 **or** #9112 (symptom A) **and** the segment-purge fix (symptom B, no PR yet)
- [ ] `DeleteByFilter` is enabled (weight 3) but only clean optimizer-on after **both** #9116 and #9056
- [ ] Multi-dense reload divergence must be fixed (no PR) before any reload assertion is reliable with the optimizer off

> Mappings to #9053/#9110, #9111/#9112, and #9056 are inferred from PR titles/descriptions and
> the root causes documented in `op/mod.rs`. Confirm each by re-enabling the gated op and
> re-running the soak against a branch that includes the candidate fix before closing it out.
