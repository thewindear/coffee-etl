"""Contiguous offset watermark tracker for high-concurrency partition consumption."""

from __future__ import annotations

import heapq
from dataclasses import dataclass, field


def _empty_int_list() -> list[int]:
    return []


def _empty_int_set() -> set[int]:
    return set()


@dataclass
class _PartitionState:
    heap: list[int] = field(default_factory=_empty_int_list)
    tracked: set[int] = field(default_factory=_empty_int_set)
    done: set[int] = field(default_factory=_empty_int_set)


class PartitionOffsetTracker:
    """Tracks out-of-order completions per (topic, partition) and advances contiguous watermarks.

    Ensures a higher offset (e.g. 102) is never committed before lower in-flight offsets (100, 101).
    """

    def __init__(self) -> None:
        self._partitions: dict[tuple[str, int], _PartitionState] = {}

    def track(self, topic: str, partition: int, offset: int) -> None:
        """Register an in-flight offset fetched from `(topic, partition)`."""
        state = self._partitions.setdefault((topic, partition), _PartitionState())
        if offset not in state.tracked and offset not in state.done:
            heapq.heappush(state.heap, offset)
            state.tracked.add(offset)

    def mark_done(self, topic: str, partition: int, offset: int) -> int | None:
        """Mark `offset` completed.

        Returns the next committable offset (`max_contiguous + 1`) if the contiguous watermark
        advanced, or None if lower offsets are still pending.
        """
        state = self._partitions.get((topic, partition))
        if state is None or offset not in state.tracked:
            return None

        state.tracked.remove(offset)
        state.done.add(offset)

        advanced_to: int | None = None
        while state.heap and state.heap[0] in state.done:
            popped = heapq.heappop(state.heap)
            state.done.remove(popped)
            advanced_to = popped + 1
        return advanced_to

    def pending_count(self, topic: str, partition: int) -> int:
        """Return number of tracked offsets not yet committed for `(topic, partition)`."""
        state = self._partitions.get((topic, partition))
        if state is None:
            return 0
        return len(state.tracked) + len(state.done)
