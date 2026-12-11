"""Bounded in-memory containers with explicit, real capacity limits."""

from __future__ import annotations

from collections import OrderedDict, deque
from typing import Any, Iterator


class CapacityError(RuntimeError):
    """Raised when a bounded structure is full and backpressure applies."""


class BoundedDict:
    """LRU dictionary with a hard capacity.

    Used for the task graph, confirmed-result cache and worker map so that
    scheduler memory stays bounded regardless of workload size.
    """

    def __init__(self, capacity: int):
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self.capacity = capacity
        self._data: OrderedDict[Any, Any] = OrderedDict()
        self.evictions = 0

    def __contains__(self, key: Any) -> bool:
        return key in self._data

    def __len__(self) -> int:
        return len(self._data)

    def __iter__(self) -> Iterator:
        return iter(self._data)

    def get(self, key: Any, default: Any = None) -> Any:
        if key in self._data:
            self._data.move_to_end(key)
            return self._data[key]
        return default

    def __getitem__(self, key: Any) -> Any:
        value = self._data[key]
        self._data.move_to_end(key)
        return value

    def __setitem__(self, key: Any, value: Any) -> None:
        if key in self._data:
            self._data.move_to_end(key)
        self._data[key] = value
        while len(self._data) > self.capacity:
            self._data.popitem(last=False)
            self.evictions += 1

    def pop(self, key: Any, default: Any = None) -> Any:
        return self._data.pop(key, default)

    def items(self):
        return self._data.items()

    def values(self):
        return self._data.values()


class BoundedQueue:
    """FIFO wait queue with a hard limit; producers get backpressure."""

    def __init__(self, capacity: int):
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self.capacity = capacity
        self._items: deque = deque()

    def __len__(self) -> int:
        return len(self._items)

    def push(self, item: Any) -> None:
        if len(self._items) >= self.capacity:
            raise CapacityError(
                f"wait queue full ({self.capacity}); client must retry later"
            )
        self._items.append(item)

    def pop(self) -> Any:
        return self._items.popleft()

    def remove(self, item: Any) -> None:
        self._items.remove(item)

    def __iter__(self) -> Iterator:
        return iter(self._items)
