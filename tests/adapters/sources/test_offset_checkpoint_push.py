"""Unit tests for PartitionOffsetTracker, CheckpointStore, and PushSource."""

from __future__ import annotations

import asyncio
from pathlib import Path

from coffee_etl.adapters.sources.checkpoint import (
    CheckpointStore,
    FileCheckpointStore,
    MemoryCheckpointStore,
)
from coffee_etl.adapters.sources.offset_tracker import PartitionOffsetTracker
from coffee_etl.adapters.sources.push import PushSource
from coffee_etl.core.contracts import PayloadRef, TaskEnvelope
from coffee_etl.core.protocols import TaskSource


def test_partition_offset_tracker_contiguous_watermark() -> None:
    tracker = PartitionOffsetTracker()
    for off in (100, 101, 102, 103):
        tracker.track("items", 0, off)
    assert tracker.pending_count("items", 0) == 4

    # Out-of-order completion: 102 and 103 finish first -> must NOT advance watermark
    assert tracker.mark_done("items", 0, 102) is None
    assert tracker.mark_done("items", 0, 103) is None

    # 100 finishes -> watermark advances to 101
    assert tracker.mark_done("items", 0, 100) == 101
    # Duplicate ack is safe no-op
    assert tracker.mark_done("items", 0, 100) is None

    # 101 finishes -> jumps across 101, 102, 103 -> commits 104!
    assert tracker.mark_done("items", 0, 101) == 104
    assert tracker.pending_count("items", 0) == 0


async def test_checkpoint_stores_memory_and_file(tmp_path: Path) -> None:
    mem = MemoryCheckpointStore()
    assert isinstance(mem, CheckpointStore)
    assert await mem.load("job1") is None
    await mem.save("job1", "cursor-10")
    assert await mem.load("job1") == "cursor-10"

    ckpt_file = tmp_path / "nested" / "ckpt.json"
    file_store = FileCheckpointStore(ckpt_file)
    assert isinstance(file_store, CheckpointStore)
    assert await file_store.load("oss_scan") is None
    await file_store.save("oss_scan", "keys/0099.html")
    assert await file_store.load("oss_scan") == "keys/0099.html"

    # Re-open from disk verifies persistence
    reopened = FileCheckpointStore(ckpt_file)
    assert await reopened.load("oss_scan") == "keys/0099.html"


async def test_push_source_submit_drain_and_callbacks() -> None:
    acked: list[str] = []
    nacked: list[tuple[str, bool]] = []

    async def on_ack(env: TaskEnvelope) -> None:
        acked.append(env.envelope_id)

    def on_nack(env: TaskEnvelope, requeue: bool) -> None:
        nacked.append((env.envelope_id, requeue))

    source = PushSource(maxsize=2, on_ack=on_ack, on_nack=on_nack)
    assert isinstance(source, TaskSource)

    e1 = TaskEnvelope(envelope_id="p1", payload_ref=PayloadRef(scheme="inline", uri="mem://1"))
    e2 = TaskEnvelope(envelope_id="p2", payload_ref=PayloadRef(scheme="inline", uri="mem://2"))

    await source.submit(e1)
    await source.submit(e2)
    await source.finish()

    fetched = [item async for item in source.fetch()]
    assert [x.envelope_id for x in fetched] == ["p1", "p2"]

    await asyncio.gather(source.ack(e1), source.nack(e2, requeue=False))
    assert acked == ["p1"]
    assert nacked == [("p2", False)]
