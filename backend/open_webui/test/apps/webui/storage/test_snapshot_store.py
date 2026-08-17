from open_webui.experimental.snapshot_store import (
    create_snapshot_row,
    get_snapshot_row,
    list_snapshot_rows,
    save_snapshot_rows,
    load_snapshot_rows,
    update_snapshot_row,
    SnapshotRow,
)


def test_save_and_reload_snapshot_rows(tmp_path):
    workspace_file = tmp_path / "workspace" / "snapshots.json"
    row = SnapshotRow(
        id="snapshot-1",
        workspace_id="workspace-1",
        title="First snapshot",
        content={"message": "hello"},
        created_at="2026-08-17T10:00:00Z",
        updated_at="2026-08-17T10:00:00Z",
    )

    save_snapshot_rows(workspace_file, [row])
    loaded_rows = load_snapshot_rows(workspace_file)

    assert len(loaded_rows) == 1
    assert loaded_rows[0] == row


def test_create_list_get_update_snapshot_row(tmp_path):
    workspace_file = tmp_path / "workspace" / "snapshots.json"

    created = create_snapshot_row(
        workspace_file,
        workspace_id="workspace-1",
        title="Initial title",
        content={"step": 1},
        created_at="2026-08-17T10:00:00Z",
        updated_at="2026-08-17T10:00:00Z",
        snapshot_id="snapshot-1",
    )

    rows = list_snapshot_rows(workspace_file)
    assert len(rows) == 1
    assert rows[0] == created

    fetched = get_snapshot_row(workspace_file, "snapshot-1")
    assert fetched is not None
    assert fetched.title == "Initial title"

    updated = update_snapshot_row(
        workspace_file,
        "snapshot-1",
        title="Updated title",
        content={"step": 2},
        updated_at="2026-08-17T11:00:00Z",
    )
    assert updated is not None
    assert updated.title == "Updated title"
    assert updated.content == {"step": 2}
    assert updated.updated_at == "2026-08-17T11:00:00Z"

    reloaded = get_snapshot_row(workspace_file, "snapshot-1")
    assert reloaded is not None
    assert reloaded.title == "Updated title"
    assert reloaded.content == {"step": 2}
