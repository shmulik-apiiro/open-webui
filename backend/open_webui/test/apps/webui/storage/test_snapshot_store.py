from open_webui.experimental import snapshot_store


def test_create_and_reload_snapshot(tmp_path):
    workspace_file = tmp_path / "snapshots.json"

    created = snapshot_store.create_snapshot(
        workspace_file=workspace_file,
        user_id="user_123",
        name="First Snapshot",
        data={"topic": "notes", "count": 1},
        tags=["draft"],
    )

    listed = snapshot_store.list_snapshots(workspace_file, user_id="user_123")
    assert len(listed) == 1
    assert listed[0].id == created.id
    assert listed[0].name == "First Snapshot"
    assert listed[0].data == {"topic": "notes", "count": 1}
    assert listed[0].tags == ["draft"]


def test_update_and_reload_snapshot(tmp_path):
    workspace_file = tmp_path / "snapshots.json"
    created = snapshot_store.create_snapshot(
        workspace_file=workspace_file,
        user_id="user_123",
        name="Initial",
        data={"topic": "notes"},
        tags=["draft"],
    )

    updated = snapshot_store.update_snapshot(
        workspace_file=workspace_file,
        snapshot_id=created.id,
        user_id="user_123",
        name="Updated",
        data={"topic": "tasks", "priority": "high"},
        tags=["final"],
    )

    reloaded = snapshot_store.get_snapshot(workspace_file, created.id, user_id="user_123")
    assert reloaded.id == created.id
    assert reloaded.name == "Updated"
    assert reloaded.data == {"topic": "tasks", "priority": "high"}
    assert reloaded.tags == ["final"]
    assert updated.updated_at == reloaded.updated_at

