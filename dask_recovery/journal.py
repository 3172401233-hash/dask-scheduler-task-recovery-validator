"""Append-only journal used to survive scheduler restarts.

The journal records only committed facts (epoch, confirmed results, write
dedup ids). Transient scheduling state (who is computing what) is rebuilt
by rescheduling after restart, which keeps replay O(committed entries).
"""

from __future__ import annotations

import json
import os
from typing import Any, Dict, List


class Journal:
    def __init__(self, path: str):
        self.path = path

    def append(self, record: Dict[str, Any]) -> None:
        os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
        with open(self.path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(record) + "\n")
            fh.flush()
            os.fsync(fh.fileno())

    def replay(self) -> List[Dict[str, Any]]:
        if not os.path.exists(self.path):
            return []
        records: List[Dict[str, Any]] = []
        with open(self.path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    records.append(json.loads(line))
        return records
