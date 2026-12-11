"""Invariant tests for the fenced scheduler recovery protocol."""

import time

import pytest

from dask_recovery.bounded import BoundedDict, BoundedQueue, CapacityError
from dask_recovery.client import Client
from dask_recovery.scheduler import Scheduler, SchedulerConfig
from dask_recovery.worker import Worker


def make_scheduler(tmp_path=None, config=None):
    journal = str(tmp_path / "journal.log") if tmp_path else None
    return Scheduler(config=config, journal_path=journal), journal


# ---------------------------------------------------------------------
# 1. Late result from an old worker must not overwrite the new result
# ---------------------------------------------------------------------
def test_late_result_after_restart_is_fenced(tmp_path):
    sched, journal = make_scheduler(tmp_path)
    old_worker = Worker("host:1", "tenant-a")
    old_worker.connect(sched)
    client = Client("tenant-a")
    client.submit(sched, "k1", run_spec="compute-v1")
    (addr, sess, key, attempt, _) = sched.dispatch()[0]
    old_epoch = sched.epoch

    # Scheduler restarts; client resubmits the same key.
    sched2 = Scheduler.recover(journal)
    assert sched2.epoch == old_epoch + 1
    client.resubmit_all(sched2)
    new_worker = Worker("host:2", "tenant-a")
    new_worker.connect(sched2)
    _, _, _, attempt2, _ = sched2.dispatch()[0]
    assert new_worker.run_assignment(sched2, "k1", attempt2, lambda: "fresh") == "accepted"

    # The old worker's late result arrives and must be rejected.
    assert old_worker.report_late(sched2, "k1", old_epoch, attempt, "stale") == "stale"
    assert sched2.get_result("k1") == "fresh"
    assert sched2.rejected_stale_results == 1


def test_one_authoritative_result_per_key_per_epoch(tmp_path):
    sched, _ = make_scheduler(tmp_path)
    w1, w2 = Worker("h1", "t"), Worker("h2", "t")
    w1.connect(sched)
    w2.connect(sched)
    sched.submit("t", "k", "spec")
    addr, sess, key, attempt, _ = sched.dispatch()[0]
    # First (authoritative) result accepted.
    assert sched.result_ready(addr, sess, key, sched.epoch, attempt, "r1") == "accepted"
    # Any second delivery for the same key/attempt is rejected.
    assert sched.result_ready(addr, sess, key, sched.epoch, attempt, "r2") == "stale"
    assert sched.get_result("k") == "r1"


# ---------------------------------------------------------------------
# 2. Resubmission of a confirmed key never recomputes
# ---------------------------------------------------------------------
def test_confirmed_results_not_recomputed(tmp_path):
    sched, journal = make_scheduler(tmp_path)
    w = Worker("h1", "t")
    w.connect(sched)
    client = Client("t")
    client.submit(sched, "kk", "spec")
    _, _, _, attempt, _ = sched.dispatch()[0]
    w.run_assignment(sched, "kk", attempt, lambda: 42)

    sched2 = Scheduler.recover(journal)
    statuses = client.resubmit_all(sched2)
    assert statuses["kk"] == "confirmed"          # served from cache
    assert len(sched2.wait_queue) == 0            # nothing requeued
    assert sched2.get_result("kk") == 42


def test_duplicate_submission_while_in_flight(tmp_path):
    sched, _ = make_scheduler(tmp_path)
    assert sched.submit("t", "k", "spec") == "accepted"
    assert sched.submit("t", "k", "spec") == "duplicate"
    assert len(sched.wait_queue) == 1


# ---------------------------------------------------------------------
# 3. Mixed graph: cached part reused, missing part recomputed, consistently
# ---------------------------------------------------------------------
def test_partial_graph_recovery(tmp_path):
    sched, journal = make_scheduler(tmp_path)
    w = Worker("h1", "t")
    w.connect(sched)
    client = Client("t")
    client.submit(sched, "a", "sa")
    client.submit(sched, "b", "sb", dependencies=("a",))
    _, _, _, att, _ = sched.dispatch()[0]
    w.run_assignment(sched, "a", att, lambda: "A")   # only "a" confirmed

    sched2 = Scheduler.recover(journal)
    statuses = client.resubmit_all(sched2)
    assert statuses["a"] == "confirmed"   # from cache
    assert statuses["b"] == "accepted"    # recomputed, deps now satisfied
    w2 = Worker("h2", "t")
    w2.connect(sched2)
    assignments = sched2.dispatch()
    assert [x[2] for x in assignments] == ["b"]


# ---------------------------------------------------------------------
# 4. Worker address reuse: old session fenced, no cross-tenant dispatch
# ---------------------------------------------------------------------
def test_address_reuse_fences_old_session(tmp_path):
    sched, _ = make_scheduler(tmp_path)
    old = Worker("host:9", "t")
    old.connect(sched)
    sched.submit("t", "k", "spec")
    _, old_sess, key, attempt, _ = sched.dispatch()[0]

    # New process reuses the same address.
    new = Worker("host:9", "t")
    new.connect(sched)
    # Old session's result is rejected even in the same epoch.
    assert sched.result_ready("host:9", old_sess, key, sched.epoch, attempt, "x") == "stale"
    # Task was rescheduled and can be completed by the new session.
    _, sess2, _, attempt2, _ = sched.dispatch()[0]
    assert sess2 == new.session
    assert sched.result_ready("host:9", sess2, key, sched.epoch, attempt2, "y") == "accepted"
    assert sched.get_result("k") == "y"


def test_no_cross_tenant_dispatch(tmp_path):
    sched, _ = make_scheduler(tmp_path)
    w_b = Worker("h-b", "tenant-b")
    w_b.connect(sched)
    sched.submit("tenant-a", "k-a", "spec")
    assert sched.dispatch() == []           # no tenant-a worker available
    w_a = Worker("h-a", "tenant-a")
    w_a.connect(sched)
    assignments = sched.dispatch()
    assert assignments[0][0] == "h-a"       # dispatched only to tenant-a


# ---------------------------------------------------------------------
# 5. Failure retry: retry XOR terminal error; final write exactly once
# ---------------------------------------------------------------------
def test_retry_fences_previous_attempt(tmp_path):
    sched, _ = make_scheduler(tmp_path, SchedulerConfig(max_attempts=3))
    w = Worker("h1", "t")
    w.connect(sched)
    sched.submit("t", "k", "spec")
    _, sess, key, att1, _ = sched.dispatch()[0]
    assert sched.task_failed("h1", sess, key, "boom") == "rescheduled"
    # Late success from the failed attempt is fenced.
    assert sched.result_ready("h1", sess, key, sched.epoch, att1, "bad") == "stale"
    _, sess, key, att2, _ = sched.dispatch()[0]
    assert att2 > att1
    assert sched.result_ready("h1", sess, key, sched.epoch, att2, "good") == "accepted"
    assert sched.get_result("k") == "good"
    # Exactly one final write despite the retry.
    assert [k for _, k in sched.final_writes] == ["k"]


def test_terminal_error_after_max_attempts(tmp_path):
    sched, _ = make_scheduler(tmp_path, SchedulerConfig(max_attempts=2))
    w = Worker("h1", "t")
    w.connect(sched)
    sched.submit("t", "k", "spec")
    _, sess, key, att1, _ = sched.dispatch()[0]
    assert sched.task_failed("h1", sess, key, "e1") == "rescheduled"
    _, sess, key, att2, _ = sched.dispatch()[0]
    assert sched.task_failed("h1", sess, key, "e2") == "errored"
    assert sched.tasks["k"].state == "errored"
    assert sched.final_writes == []          # no write for a failed task


def test_final_write_dedup_across_restart(tmp_path):
    sched, journal = make_scheduler(tmp_path)
    w = Worker("h1", "t")
    w.connect(sched)
    sched.submit("t", "k", "spec")
    _, sess, key, att, _ = sched.dispatch()[0]
    sched.result_ready("h1", sess, key, sched.epoch, att, "v")
    assert len(sched.final_writes) == 1

    sched2 = Scheduler.recover(journal)
    # Recovered scheduler re-confirms from journal: must not write again.
    sched2._confirm("k", "v")
    assert len(sched2.final_writes) == 0


# ---------------------------------------------------------------------
# 6. Recovery within 3 seconds; throughput >= 75% of baseline
# ---------------------------------------------------------------------
def test_recovery_under_3_seconds(tmp_path):
    sched, journal = make_scheduler(tmp_path)
    w = Worker("h1", "t")
    w.connect(sched)
    n = 5000
    for i in range(n):
        sched.submit("t", f"k{i}", "spec")
    for i in range(n):
        # confirm directly to build a large journal quickly
        sched._confirm(f"k{i}", i)
    started = time.monotonic()
    sched2 = Scheduler.recover(journal)
    elapsed = time.monotonic() - started
    assert elapsed < 3.0
    assert len(sched2.confirmed) == n


def test_throughput_above_75_percent_baseline(tmp_path):
    def run_batch(sched, n):
        w = Worker("h1", "t")
        w.connect(sched)
        started = time.monotonic()
        for i in range(n):
            sched.submit("t", f"t{i}", "spec")
            for addr, sess, key, att, _ in sched.dispatch():
                sched.result_ready(addr, sess, key, sched.epoch, att, i)
        return n / (time.monotonic() - started)

    baseline_sched, journal = make_scheduler(tmp_path)
    baseline = run_batch(baseline_sched, 2000)

    recovered = Scheduler.recover(journal)
    recovered_rate = run_batch(recovered, 2000)
    assert recovered_rate >= 0.75 * baseline


# ---------------------------------------------------------------------
# 7. Real memory bounds on every structure
# ---------------------------------------------------------------------
def test_bounded_dict_evicts_lru():
    d = BoundedDict(3)
    for i in range(5):
        d[i] = i
    assert len(d) == 3
    assert 0 not in d and 1 not in d
    assert d.evictions == 2


def test_wait_queue_backpressure():
    q = BoundedQueue(2)
    q.push("a")
    q.push("b")
    with pytest.raises(CapacityError):
        q.push("c")


def test_scheduler_memory_bounds(tmp_path):
    cfg = SchedulerConfig(max_tasks=10, max_confirmed=5, max_workers=3,
                          max_waiting=4, max_write_dedup=5)
    sched, _ = make_scheduler(tmp_path, cfg)
    for i in range(50):
        try:
            sched.submit("t", f"k{i}", "spec")
        except CapacityError:
            pass
    assert len(sched.tasks) <= 10
    assert len(sched.wait_queue) <= 4
    for i in range(10):
        sched.register_worker(f"h{i}", "t")
    assert len(sched.workers) <= 3


# ---------------------------------------------------------------------
# 8. Unaffected jobs keep running across a restart
# ---------------------------------------------------------------------
def test_unaffected_jobs_continue_after_recovery(tmp_path):
    sched, journal = make_scheduler(tmp_path)
    w = Worker("h1", "t")
    w.connect(sched)
    # Unaffected, already-confirmed job.
    sched.submit("t", "done-1", "spec")
    _, sess, key, att, _ = sched.dispatch()[0]
    sched.result_ready("h1", sess, key, sched.epoch, att, "ok")

    sched2 = Scheduler.recover(journal)
    assert sched2.get_result("done-1") == "ok"   # survives restart
    # New work on the recovered scheduler proceeds normally.
    w2 = Worker("h2", "t")
    w2.connect(sched2)
    sched2.submit("t", "new-1", "spec")
    _, sess2, key2, att2, _ = sched2.dispatch()[0]
    assert sched2.result_ready("h2", sess2, key2, sched2.epoch, att2, "v") == "accepted"
