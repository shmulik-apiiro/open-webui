import json
import tarfile

from open_webui.experimental.snapshot_store import (
    SnapshotBulkPatchSummary,
    create_snapshot_row,
    bulk_patch_rows,
    get_snapshot_row,
    import_snapshot_rows_from_archive,
    load_resume_payload,
    list_snapshot_rows,
    query_snapshot_rows,
    save_resume_payload,
    save_snapshot_rows,
    load_snapshot_rows,
    update_snapshot_row_fingerprints,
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


def test_query_snapshot_rows_filters_by_free_form_expression(tmp_path):
    workspace_file = tmp_path / "workspace" / "snapshots.json"
    save_snapshot_rows(
        workspace_file,
        [
            SnapshotRow(
                id="snapshot-1",
                workspace_id="workspace-1",
                title="Alpha release",
                content={"message": "hello world", "tag": "alpha"},
                created_at="2026-08-17T10:00:00Z",
                updated_at="2026-08-17T10:00:00Z",
            ),
            SnapshotRow(
                id="snapshot-2",
                workspace_id="workspace-2",
                title="Beta release",
                content={"message": "goodbye", "tag": "beta"},
                created_at="2026-08-17T10:05:00Z",
                updated_at="2026-08-17T10:05:00Z",
            ),
        ],
    )

    by_title = query_snapshot_rows(workspace_file, filter_expression="Alpha")
    assert [row.id for row in by_title] == ["snapshot-1"]

    by_content = query_snapshot_rows(workspace_file, filter_expression="beta")
    assert [row.id for row in by_content] == ["snapshot-2"]

    missing = query_snapshot_rows(workspace_file, filter_expression="does-not-exist")
    assert missing == []


def test_query_snapshot_rows_supports_limit_and_offset(tmp_path):
    workspace_file = tmp_path / "workspace" / "snapshots.json"
    save_snapshot_rows(
        workspace_file,
        [
            SnapshotRow(
                id="snapshot-1",
                workspace_id="workspace-1",
                title="Filtered row 1",
                content={"group": "set-a"},
                created_at="2026-08-17T10:00:00Z",
                updated_at="2026-08-17T10:00:00Z",
            ),
            SnapshotRow(
                id="snapshot-2",
                workspace_id="workspace-1",
                title="Filtered row 2",
                content={"group": "set-a"},
                created_at="2026-08-17T10:01:00Z",
                updated_at="2026-08-17T10:01:00Z",
            ),
            SnapshotRow(
                id="snapshot-3",
                workspace_id="workspace-1",
                title="Filtered row 3",
                content={"group": "set-a"},
                created_at="2026-08-17T10:02:00Z",
                updated_at="2026-08-17T10:02:00Z",
            ),
        ],
    )

    first_page = query_snapshot_rows(
        workspace_file, filter_expression="Filtered row", limit=2, offset=0
    )
    assert [row.id for row in first_page] == ["snapshot-1", "snapshot-2"]

    second_page = query_snapshot_rows(
        workspace_file, filter_expression="Filtered row", limit=2, offset=2
    )
    assert [row.id for row in second_page] == ["snapshot-3"]

    no_limit = query_snapshot_rows(
        workspace_file, filter_expression="Filtered row", offset=1
    )
    assert [row.id for row in no_limit] == ["snapshot-2", "snapshot-3"]


def test_save_and_load_resume_payload_round_trip(tmp_path):
    workspace_dir = tmp_path / "workspace"
    payload = {
        "selected_workspace_id": "workspace-1",
        "selected_snapshot_id": "snapshot-2",
        "selected_file_ids": ["file-1", "file-2"],
        "view": {"tab": "files", "expanded": True},
    }

    save_resume_payload(workspace_dir, payload)
    loaded = load_resume_payload(workspace_dir)

    assert loaded == payload


def test_load_resume_payload_returns_none_when_missing(tmp_path):
    workspace_dir = tmp_path / "workspace"

    loaded = load_resume_payload(workspace_dir)

    assert loaded is None


def test_update_snapshot_row_fingerprints_is_deterministic_for_repeated_inputs():
    rows_one = [
        SnapshotRow(
            id="snapshot-a",
            workspace_id="workspace-1",
            title="Row A",
            content={"step": 1},
            created_at="2026-08-17T10:00:00Z",
            updated_at="2026-08-17T10:00:00Z",
        ),
        SnapshotRow(
            id="snapshot-b",
            workspace_id="workspace-1",
            title="Row B",
            content={"step": 2},
            created_at="2026-08-17T10:01:00Z",
            updated_at="2026-08-17T10:01:00Z",
        ),
    ]
    rows_two = [
        SnapshotRow(
            id="other-a",
            workspace_id="workspace-2",
            title="Other A",
            content={"k": "v"},
            created_at="2026-08-17T11:00:00Z",
            updated_at="2026-08-17T11:00:00Z",
        ),
        SnapshotRow(
            id="other-b",
            workspace_id="workspace-2",
            title="Other B",
            content={"k": "w"},
            created_at="2026-08-17T11:01:00Z",
            updated_at="2026-08-17T11:01:00Z",
        ),
    ]

    update_snapshot_row_fingerprints(
        rows_one,
        branch="feature/snapshot",
        base_sha="abc123",
        step_ids=["step-1", "step-2"],
    )
    update_snapshot_row_fingerprints(
        rows_two,
        branch="feature/snapshot",
        base_sha="abc123",
        step_ids=["step-1", "step-2"],
    )

    assert rows_one[0].id == rows_one[1].id
    assert rows_two[0].id == rows_two[1].id
    assert rows_one[0].id == rows_two[0].id


def test_update_snapshot_row_fingerprints_changes_with_input():
    rows_a = [
        SnapshotRow(
            id="snapshot-a",
            workspace_id="workspace-1",
            title="Row A",
            content={"step": 1},
            created_at="2026-08-17T10:00:00Z",
            updated_at="2026-08-17T10:00:00Z",
        )
    ]
    rows_b = [
        SnapshotRow(
            id="snapshot-b",
            workspace_id="workspace-1",
            title="Row B",
            content={"step": 2},
            created_at="2026-08-17T10:01:00Z",
            updated_at="2026-08-17T10:01:00Z",
        )
    ]

    update_snapshot_row_fingerprints(
        rows_a,
        branch="feature/snapshot",
        base_sha="abc123",
        step_ids=["step-1", "step-2"],
    )
    update_snapshot_row_fingerprints(
        rows_b,
        branch="feature/snapshot",
        base_sha="abc124",
        step_ids=["step-1", "step-2"],
    )

    assert rows_a[0].id != rows_b[0].id


def test_bulk_patch_rows_returns_counts_and_applies_changes(tmp_path):
    workspace_file = tmp_path / "workspace" / "snapshots.json"
    save_snapshot_rows(
        workspace_file,
        [
            SnapshotRow(
                id="snapshot-1",
                workspace_id="workspace-1",
                title="First",
                content={"status": "old"},
                created_at="2026-08-17T10:00:00Z",
                updated_at="2026-08-17T10:00:00Z",
            ),
            SnapshotRow(
                id="snapshot-2",
                workspace_id="workspace-1",
                title="Second",
                content={"status": "old"},
                created_at="2026-08-17T10:01:00Z",
                updated_at="2026-08-17T10:01:00Z",
            ),
        ],
    )

    summary = bulk_patch_rows(
        workspace_file,
        patch={"title": "Patched", "content": {"status": "new"}},
    )

    assert summary == SnapshotBulkPatchSummary(before_count=2, after_count=2)
    rows = list_snapshot_rows(workspace_file)
    assert [row.title for row in rows] == ["Patched", "Patched"]
    assert [row.content for row in rows] == [{"status": "new"}, {"status": "new"}]

    repeat_summary = bulk_patch_rows(
        workspace_file,
        patch={"title": "Patched", "content": {"status": "new"}},
    )
    assert repeat_summary == SnapshotBulkPatchSummary(before_count=0, after_count=0)


def test_bulk_patch_rows_respects_row_id_filter(tmp_path):
    workspace_file = tmp_path / "workspace" / "snapshots.json"
    save_snapshot_rows(
        workspace_file,
        [
            SnapshotRow(
                id="snapshot-1",
                workspace_id="workspace-1",
                title="Original 1",
                content={"x": 1},
                created_at="2026-08-17T10:00:00Z",
                updated_at="2026-08-17T10:00:00Z",
            ),
            SnapshotRow(
                id="snapshot-2",
                workspace_id="workspace-1",
                title="Original 2",
                content={"x": 2},
                created_at="2026-08-17T10:01:00Z",
                updated_at="2026-08-17T10:01:00Z",
            ),
        ],
    )

    summary = bulk_patch_rows(
        workspace_file,
        patch={"title": "Filtered Patch"},
        row_ids=["snapshot-2"],
    )
    assert summary == SnapshotBulkPatchSummary(before_count=1, after_count=1)

    rows_by_id = {row.id: row for row in list_snapshot_rows(workspace_file)}
    assert rows_by_id["snapshot-1"].title == "Original 1"
    assert rows_by_id["snapshot-2"].title == "Filtered Patch"
