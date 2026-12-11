"""Fenced task-result recovery protocol for a Dask-like scheduler.

Guarantees implemented here:

* One authoritative result per task key per epoch (epoch + attempt fencing).
* Late results from pre-restart workers never overwrite newer state.
* Confirmed results are never recomputed on resubmission (dedup cache).
* Worker address reuse is safe: sessions are token-scoped and tenant-scoped.
* A failed task is either rescheduled (new attempt) or erred -- never both.
* Final writes are idempotent (dedup by deterministic write id).
* All in-memory structures (task graph, results, worker map, wait queues)
  have real, configurable capacity limits.
"""

from .scheduler import Scheduler, SchedulerConfig
from .worker import Worker
from .client import Client

__all__ = ["Scheduler", "SchedulerConfig", "Worker", "Client"]
