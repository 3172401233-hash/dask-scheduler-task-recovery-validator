"""Scheduler with epoch-fenced results and bounded memory.

Core invariants
---------------
F1  A result is accepted only when (epoch, attempt, session) all match the
    scheduler's current authoritative record for that key. Late results from
    old workers or old epochs are rejected and can never overwrite state.
F2  A key that reached ``memory`` is recorded in ``confirmed``; resubmission
    of the same key is served from cache and never recomputed.
F3  Worker identity is (address, session_token, tenant). Address reuse by a
    new process yields a new token; assignments and results are fenced by
    token, and dispatch never crosses tenants.
F4  A failed task is rescheduled with a strictly greater attempt id (old
    attempts fenced) or terminally erred. Never both.
F5  The final write for a key is committed exactly once, deduplicated by a
    deterministic write id, even across retries and restarts.
"""

from __future__ import annotations

import hashlib
import itertools
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from .bounded import BoundedDict, BoundedQueue, CapacityError
from .journal import Journal

RELEASED = "released"
WAITING = "waiting"        # dependencies not ready
QUEUED = "queued"          # ready, in the dispatch wait queue
PROCESSING = "processing"  # assigned to a worker session
MEMORY = "memory"          # authoritative result confirmed
ERRORED = "errored"        # terminally failed

TERMINAL = (MEMORY, ERRORED)


@dataclass
class SchedulerConfig:
    max_tasks: int = 100_000          # task graph memory bound
    max_confirmed: int = 100_000      # confirmed-result cache bound
    max_workers: int = 10_000         # worker map bound
    max_waiting: int = 50_000         # dispatch wait-queue bound
    max_write_dedup: int = 200_000    # final-write dedup set bound
    max_attempts: int = 3             # retries before terminal error


@dataclass
class TaskState:
    key: str
    tenant: str
    state: str = RELEASED
    attempt: int = 0
    run_spec: Any = None
    dependencies: Tuple[str, ...] = ()
    assigned: Optional[Tuple[str, str]] = None  # (address, session)
    result: Any = None
    error: Optional[str] = None


@dataclass
class WorkerRecord:
    address: str
    session: str
    tenant: str
    processing: set = field(default_factory=set)


class Scheduler:
    def __init__(
        self,
        config: Optional[SchedulerConfig] = None,
        journal_path: Optional[str] = None,
        epoch: int = 0,
        _recovering: bool = False,
    ):
        self.config = config or SchedulerConfig()
        self.epoch = epoch
        self.tasks: BoundedDict = BoundedDict(self.config.max_tasks)
        self.confirmed: BoundedDict = BoundedDict(self.config.max_confirmed)
        self.workers: BoundedDict = BoundedDict(self.config.max_workers)
        self.wait_queue: BoundedQueue = BoundedQueue(self.config.max_waiting)
        self.write_dedup: BoundedDict = BoundedDict(self.config.max_write_dedup)
        self.journal = Journal(journal_path) if journal_path else None
        self._attempt_counter = itertools.count(1)
        self.accepted_results = 0
        self.rejected_stale_results = 0
        self.recomputes_of_confirmed = 0
        self.final_writes: List[Tuple[str, str]] = []  # (write_id, key)
        self.recovery_seconds: Optional[float] = None
        if not _recovering and self.journal:
            self.journal.append({"type": "epoch", "epoch": self.epoch})

    # ------------------------------------------------------------------
    # Recovery
    # ------------------------------------------------------------------
    @classmethod
    def recover(cls, journal_path: str, config: Optional[SchedulerConfig] = None) -> "Scheduler":
        """Rebuild a scheduler from its journal after a crash/restart.

        The epoch is bumped, fencing every result from pre-restart workers.
        Confirmed results and write-dedup ids are restored so nothing that
        was already confirmed is recomputed or rewritten.
        """
        started = time.monotonic()
        journal = Journal(journal_path)
        records = journal.replay()
        epoch = 0
        for rec in records:
            if rec["type"] == "epoch":
                epoch = max(epoch, rec["epoch"])
        sched = cls(config=config, journal_path=journal_path,
                    epoch=epoch + 1, _recovering=True)
        for rec in records:
            if rec["type"] == "confirmed":
                sched.confirmed[rec["key"]] = rec["result"]
            elif rec["type"] == "write":
                sched.write_dedup[rec["write_id"]] = rec["key"]
        sched.journal.append({"type": "epoch", "epoch": sched.epoch})
        sched.recovery_seconds = time.monotonic() - started
        return sched

    # ------------------------------------------------------------------
    # Worker registration (address reuse safe, tenant scoped)
    # ------------------------------------------------------------------
    def register_worker(self, address: str, tenant: str) -> str:
        """Register a worker process; returns its unique session token."""
        old = self.workers.get(address)
        if old is not None:
            # Address reused by a new process: fence the old session.
            self._release_worker_tasks(old)
        session = uuid.uuid4().hex
        self.workers[address] = WorkerRecord(
            address=address, session=session, tenant=tenant
        )
        return session

    def _release_worker_tasks(self, record: WorkerRecord) -> None:
        for key in list(record.processing):
            task = self.tasks.get(key)
            if task and task.state == PROCESSING and task.assigned == (
                record.address, record.session,
            ):
                self._reschedule(task, reason="worker-lost")
        record.processing.clear()

    # ------------------------------------------------------------------
    # Submission
    # ------------------------------------------------------------------
    def submit(
        self,
        tenant: str,
        key: str,
        run_spec: Any,
        dependencies: Tuple[str, ...] = (),
    ) -> str:
        """Submit (or idempotently resubmit) a task key.

        Returns "confirmed" (served from cache, no recompute),
        "duplicate" (already in flight), or "accepted".
        """
        if key in self.confirmed:
            return "confirmed"
        task = self.tasks.get(key)
        if task is not None and task.state not in TERMINAL:
            return "duplicate"
        if task is not None and task.state == MEMORY:
            self.confirmed[key] = task.result
            return "confirmed"
        task = TaskState(
            key=key, tenant=tenant, run_spec=run_spec, dependencies=dependencies
        )
        self.tasks[key] = task
        self._maybe_enqueue(task)
        return "accepted"

    def _maybe_enqueue(self, task: TaskState) -> None:
        if all(dep in self.confirmed for dep in task.dependencies):
            task.state = QUEUED
            self.wait_queue.push(task.key)
        else:
            task.state = WAITING

    # ------------------------------------------------------------------
    # Dispatch
    # ------------------------------------------------------------------
    def dispatch(self) -> List[Tuple[str, str, str, int, Any]]:
        """Assign queued tasks to idle workers of the same tenant.

        Returns assignments as (address, session, key, attempt, run_spec).
        """
        assignments = []
        idle = [w for w in self.workers.values() if not w.processing]
        idx = 0
        while len(self.wait_queue) and idx < len(idle):
            key = self.wait_queue.pop()
            task = self.tasks.get(key)
            if task is None or task.state != QUEUED:
                continue
            worker = None
            for j in range(idx, len(idle)):
                if idle[j].tenant == task.tenant:
                    worker = idle[j]
                    idx = j + 1
                    break
            if worker is None:
                self.wait_queue.push(key)  # no eligible same-tenant worker
                break
            task.attempt = next(self._attempt_counter)
            task.state = PROCESSING
            task.assigned = (worker.address, worker.session)
            worker.processing.add(key)
            assignments.append(
                (worker.address, worker.session, key, task.attempt, task.run_spec)
            )
        return assignments

    # ------------------------------------------------------------------
    # Result handling (fenced)
    # ------------------------------------------------------------------
    def result_ready(
        self,
        address: str,
        session: str,
        key: str,
        epoch: int,
        attempt: int,
        result: Any,
    ) -> str:
        """Accept or reject a worker result. Returns "accepted"|"stale"."""
        worker = self.workers.get(address)
        if worker is None or worker.session != session:
            self.rejected_stale_results += 1
            return "stale"  # unknown or reused address with an old token
        if epoch != self.epoch:
            self.rejected_stale_results += 1
            return "stale"  # pre-restart result
        task = self.tasks.get(key)
        if (
            task is None
            or task.state != PROCESSING
            or task.attempt != attempt
            or task.assigned != (address, session)
        ):
            self.rejected_stale_results += 1
            return "stale"  # superseded attempt or unknown key

        task.state = MEMORY
        task.result = result
        task.assigned = None
        worker.processing.discard(key)
        self.accepted_results += 1
        self._confirm(key, result)
        self._unblock_dependents(key)
        return "accepted"

    def _confirm(self, key: str, result: Any) -> None:
        first_time = key not in self.confirmed
        self.confirmed[key] = result
        if first_time:
            self._final_write(key, result)
            if self.journal:
                self.journal.append(
                    {"type": "confirmed", "key": key, "result": result}
                )

    def _final_write(self, key: str, result: Any) -> None:
        """Exactly-once final write, deduplicated by deterministic write id."""
        write_id = hashlib.sha256(key.encode()).hexdigest()
        if write_id in self.write_dedup:
            return  # retry or post-recovery duplicate: never write twice
        self.write_dedup[write_id] = key
        self.final_writes.append((write_id, key))
        if self.journal:
            self.journal.append({"type": "write", "write_id": write_id, "key": key})

    def _unblock_dependents(self, key: str) -> None:
        for task in list(self.tasks.values()):
            if task.state == WAITING and key in task.dependencies:
                self._maybe_enqueue(task)

    # ------------------------------------------------------------------
    # Failure handling: retry XOR terminal error, never two results
    # ------------------------------------------------------------------
    def task_failed(self, address: str, session: str, key: str, error: str) -> str:
        worker = self.workers.get(address)
        if worker is None or worker.session != session:
            return "stale"
        task = self.tasks.get(key)
        if task is None or task.state != PROCESSING:
            return "stale"
        worker.processing.discard(key)
        if task.attempt >= self.config.max_attempts:
            task.state = ERRORED
            task.error = error
            task.assigned = None
            return "errored"
        self._reschedule(task, reason=error)
        return "rescheduled"

    def _reschedule(self, task: TaskState, reason: str) -> None:
        # New attempt id on next dispatch fences any in-flight old attempt.
        task.state = RELEASED
        task.assigned = None
        self._maybe_enqueue(task)

    # ------------------------------------------------------------------
    # Reads
    # ------------------------------------------------------------------
    def get_result(self, key: str) -> Any:
        if key in self.confirmed:
            return self.confirmed[key]
        task = self.tasks.get(key)
        if task and task.state == MEMORY:
            return task.result
        raise KeyError(key)
