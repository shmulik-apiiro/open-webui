import json
import tarfile

from open_webui.experimental.snapshot_store import (
    create_snapshot_row,
    get_snapshot_row,
    import_snapshot_rows_from_archive,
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


def test_import_snapshot_rows_from_archive_adds_rows(tmp_path):
    workspace_file = tmp_path / "workspace" / "snapshots.json"
    archive_file = tmp_path / "snapshots.tar.gz"
    archive_input_file = tmp_path / "incoming.json"

    archive_input_file.write_text(
        json.dumps(
            [
                {
                    "id": "snapshot-1",
                    "workspace_id": "workspace-1",
                    "title": "Imported one",
                    "content": {"k": "v1"},
                    "created_at": "2026-08-17T10:00:00Z",
                    "updated_at": "2026-08-17T10:00:00Z",
                },
                {
                    "id": "snapshot-2",
                    "workspace_id": "workspace-1",
                    "title": "Imported two",
                    "content": {"k": "v2"},
                    "created_at": "2026-08-17T10:01:00Z",
                    "updated_at": "2026-08-17T10:01:00Z",
                },
            ]
        ),
        encoding="utf-8",
    )
    with tarfile.open(archive_file, "w:gz") as tar:
        tar.add(archive_input_file, arcname="snapshots.json")

    summary = import_snapshot_rows_from_archive(workspace_file, archive_file)

    assert summary.added == 2
    assert summary.updated == 0
    assert summary.skipped == 0
    assert len(list_snapshot_rows(workspace_file)) == 2


def test_import_snapshot_rows_from_archive_merges_by_row_id(tmp_path):
    workspace_file = tmp_path / "workspace" / "snapshots.json"
    archive_file = tmp_path / "snapshots.tar.gz"
    archive_input_file = tmp_path / "incoming.json"

    save_snapshot_rows(
        workspace_file,
        [
            SnapshotRow(
                id="snapshot-1",
                workspace_id="workspace-1",
                title="Original title",
                content={"message": "before"},
                created_at="2026-08-17T10:00:00Z",
                updated_at="2026-08-17T10:00:00Z",
            ),
            SnapshotRow(
                id="snapshot-2",
                workspace_id="workspace-1",
                title="Unchanged title",
                content={"message": "same"},
                created_at="2026-08-17T10:01:00Z",
                updated_at="2026-08-17T10:01:00Z",
            ),
        ],
    )

    archive_input_file.write_text(
        json.dumps(
            [
                {
                    "id": "snapshot-1",
                    "workspace_id": "workspace-1",
                    "title": "Updated title",
                    "content": {"message": "after"},
                    "created_at": "2026-08-17T10:00:00Z",
                    "updated_at": "2026-08-17T11:00:00Z",
                },
                {
                    "id": "snapshot-2",
                    "workspace_id": "workspace-1",
                    "title": "Unchanged title",
                    "content": {"message": "same"},
                    "created_at": "2026-08-17T10:01:00Z",
                    "updated_at": "2026-08-17T10:01:00Z",
                },
                {
                    "id": "snapshot-3",
                    "workspace_id": "workspace-1",
                    "title": "Brand new",
                    "content": {"message": "new"},
                    "created_at": "2026-08-17T12:00:00Z",
                    "updated_at": "2026-08-17T12:00:00Z",
                },
            ]
        ),
        encoding="utf-8",
    )
    with tarfile.open(archive_file, "w:gz") as tar:
        tar.add(archive_input_file, arcname="snapshots.json")

    summary = import_snapshot_rows_from_archive(workspace_file, archive_file)

    assert summary.added == 1
    assert summary.updated == 1
    assert summary.skipped == 1

    rows_by_id = {row.id: row for row in list_snapshot_rows(workspace_file)}
    assert rows_by_id["snapshot-1"].title == "Updated title"
    assert rows_by_id["snapshot-1"].content == {"message": "after"}
    assert rows_by_id["snapshot-3"].title == "Brand new"
