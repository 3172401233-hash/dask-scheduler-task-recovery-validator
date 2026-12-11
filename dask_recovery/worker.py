"""Worker that speaks the fenced protocol."""

from __future__ import annotations

from typing import Any, Callable, Dict, Optional

from .scheduler import Scheduler


class Worker:
    """A worker process bound to one (address, session, tenant)."""

    def __init__(self, address: str, tenant: str):
        self.address = address
        self.tenant = tenant
        self.session: Optional[str] = None

    def connect(self, scheduler: Scheduler) -> None:
        self.session = scheduler.register_worker(self.address, self.tenant)

    def run_assignment(
        self,
        scheduler: Scheduler,
        key: str,
        attempt: int,
        fn: Callable[[], Any],
    ) -> str:
        """Execute and report; the scheduler decides if it still counts."""
        try:
            result = fn()
        except Exception as exc:  # noqa: BLE001
            return scheduler.task_failed(
                self.address, self.session, key, str(exc)
            )
        return scheduler.result_ready(
            self.address, self.session, key,
            scheduler.epoch, attempt, result,
        )

    def report_late(
        self,
        scheduler: Scheduler,
        key: str,
        epoch: int,
        attempt: int,
        result: Any,
    ) -> str:
        """Deliver a result computed earlier (e.g. across a restart)."""
        return scheduler.result_ready(
            self.address, self.session, key, epoch, attempt, result
        )
