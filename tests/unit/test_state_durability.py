from __future__ import annotations

from actorflow.state.base import SnapshotRecord
from actorflow.state.checkpoint import FileCheckpointStore, WorkflowCheckpoint
from actorflow.state.eventsourced import EventSourcedState, FileEventStore
from actorflow.state.snapshot import FileSnapshotStore


async def test_file_checkpoint_store_round_trip(tmp_path):
    store = FileCheckpointStore(tmp_path / "checkpoints")
    checkpoint = WorkflowCheckpoint(
        workflow_name="order-flow",
        step_name="charged",
        state={"order_id": "o-1", "paid": True},
        completed_steps=("created", "charged"),
        metadata={"attempt": 1},
    )
    await store.save(checkpoint)

    reloaded = FileCheckpointStore(tmp_path / "checkpoints")
    latest = await reloaded.latest("order-flow")
    assert latest is not None
    assert latest.step_name == "charged"
    assert latest.state["paid"] is True
    assert latest.completed_steps == ("created", "charged")


async def test_file_snapshot_store_round_trip(tmp_path):
    store = FileSnapshotStore(tmp_path / "snapshots")
    await store.save(SnapshotRecord(actor_id="cart-1", version=2, state={"items": 3}, metadata={"source": "test"}))

    reloaded = FileSnapshotStore(tmp_path / "snapshots")
    latest = await reloaded.latest("cart-1")
    assert latest is not None
    assert latest.version == 2
    assert latest.state["items"] == 3
    assert latest.metadata["source"] == "test"


async def test_file_event_store_and_rehydrate(tmp_path):
    store = FileEventStore(tmp_path / "events")
    state = EventSourcedState(
        stream="inventory-1",
        event_store=store,
        initial_state={"stock": 0},
        reducer=lambda current, event: {**current, "stock": current["stock"] + event.payload.get("delta", 0)},
    )
    await state.append("stock_added", {"delta": 5})
    await state.append("stock_removed", {"delta": -2})

    reloaded_store = FileEventStore(tmp_path / "events")
    reloaded_state = EventSourcedState(
        stream="inventory-1",
        event_store=reloaded_store,
        initial_state={"stock": 0},
        reducer=lambda current, event: {**current, "stock": current["stock"] + event.payload.get("delta", 0)},
    )
    assert await reloaded_store.latest_sequence("inventory-1") == 0
    assert await reloaded_state.rehydrate() == {"stock": 3}
    assert await reloaded_store.latest_sequence("inventory-1") == 2
