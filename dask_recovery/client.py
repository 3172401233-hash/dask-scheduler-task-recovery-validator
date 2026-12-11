"""Client that resubmits safely after scheduler restarts."""

from __future__ import annotations

from typing import Any, Dict, Tuple

from .scheduler import Scheduler


class Client:
    def __init__(self, tenant: str):
        self.tenant = tenant
        self.submissions: Dict[str, Tuple[Any, Tuple[str, ...]]] = {}

    def submit(
        self, scheduler: Scheduler, key: str, run_spec: Any,
        dependencies: Tuple[str, ...] = (),
    ) -> str:
        self.submissions[key] = (run_spec, dependencies)
        return scheduler.submit(self.tenant, key, run_spec, dependencies)

    def resubmit_all(self, scheduler: Scheduler) -> Dict[str, str]:
        """After a scheduler restart, replay desired keys idempotently."""
        statuses = {}
        for key, (run_spec, deps) in self.submissions.items():
            statuses[key] = scheduler.submit(self.tenant, key, run_spec, deps)
        return statuses
