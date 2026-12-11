# Fenced Task-Result Recovery Protocol

Design for making a Dask-like scheduler safe across restarts, worker
address reuse, retries, and client resubmission.

## Problem

Scheduler restart while workers still execute: the client resubmits the
same keys, a late result from an old worker overwrites the new result,
part of the graph is served from cache while another part is recomputed,
reused worker addresses route tasks to the wrong machine, and retries
cause the final write to happen twice.

## Mechanisms

### 1. Epoch fencing (one authoritative result per key per epoch)
- The scheduler persists a monotonically increasing `epoch` in its
  journal (`journal.py`); every restart bumps it.
- Every result carries `(key, epoch, attempt, session)`. It is accepted
  only if all four match the scheduler's authoritative record
  (`Scheduler.result_ready`). Late results from pre-restart workers fail
  the epoch check and are dropped — they can never overwrite newer state.

### 2. Attempt fencing (failure = retry XOR error, never two results)
- Each dispatch assigns a strictly increasing `attempt` id. On failure,
  the task is rescheduled (new attempt, old attempts fenced) up to
  `max_attempts`, then terminally `errored`. A late success from a
  superseded attempt is rejected.

### 3. Confirmed-result dedup (zero recompute of confirmed keys)
- Confirmed results are journaled and restored on recovery. Resubmission
  of a confirmed key returns `"confirmed"` from cache; an in-flight
  duplicate returns `"duplicate"`. Neither recomputes.

### 4. Session-token worker identity (safe address reuse, tenant isolation)
- Worker identity is `(address, session_token, tenant)`. Re-registration
  on a reused address issues a fresh token and fences the old session's
  in-flight tasks. Dispatch only assigns tasks to workers of the same
  tenant, so tasks/data never cross tenants via address reuse.

### 5. Exactly-once final write
- The final write is committed under a deterministic
  `write_id = sha256(key)` kept in a journaled dedup set. Retries and
  post-recovery re-confirms hit the dedup set and do not write twice.

### 6. Bounded memory
- Task graph, confirmed-result cache, worker map, and write-dedup set are
  LRU-bounded (`BoundedDict`); the dispatch wait queue is a `BoundedQueue`
  that applies backpressure (`CapacityError`) instead of growing without
  limit.

## SLOs (verified in `tests/test_recovery.py`)
- Recovery < 3 s: journal replay is O(committed entries); transient
  scheduling state is rebuilt by rescheduling, not replayed.
- Throughput >= 75% of baseline on the recovered scheduler.
- Recompute of confirmed results: 0 (dedup cache + journal restore).
- Unaffected jobs continue: confirmed results survive restart; new work
  dispatches normally on the recovered scheduler.

## Layout
- `dask_recovery/scheduler.py` — fenced scheduler core
- `dask_recovery/worker.py` / `client.py` — protocol peers
- `dask_recovery/journal.py` — append-only WAL with fsync
- `dask_recovery/bounded.py` — capacity-limited containers
- `tests/test_recovery.py` — 16 invariant/SLO tests
