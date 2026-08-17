import io
import json
import tarfile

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


def _write_archive(path, members):
    with tarfile.open(path, "w:gz") as archive:
        for name, payload in members:
            encoded = json.dumps(payload).encode("utf-8")
            info = tarfile.TarInfo(name=name)
            info.size = len(encoded)
            archive.addfile(info, io.BytesIO(encoded))


def test_import_snapshots_from_archive_adds_and_updates_and_skips(tmp_path):
    workspace_file = tmp_path / "snapshots.json"
    existing = snapshot_store.create_snapshot(
        workspace_file=workspace_file,
        user_id="user_123",
        name="Initial",
        data={"topic": "notes"},
        tags=["draft"],
    )
    old_updated_at = existing.updated_at
    existing.data = {"topic": "existing"}
    existing.updated_at = "2026-01-01T00:00:00Z"
    snapshot_store._write_rows(workspace_file, [existing])

    archive_file = tmp_path / "import.tar.gz"
    _write_archive(
        archive_file,
        [
            (
                "new.json",
                {
                    "id": "snap_new123",
                    "user_id": "user_123",
                    "name": "New Snapshot",
                    "data": {"topic": "new"},
                    "tags": ["new"],
                    "created_at": "2026-01-02T00:00:00Z",
                    "updated_at": "2026-01-02T00:00:00Z",
                },
            ),
            (
                "update.json",
                {
                    "id": existing.id,
                    "user_id": "user_123",
                    "name": "Updated Snapshot",
                    "data": {"topic": "updated"},
                    "tags": ["final"],
                    "created_at": "1999-01-01T00:00:00Z",
                    "updated_at": "2026-02-01T00:00:00Z",
                },
            ),
            (
                "skip.json",
                {
                    "id": existing.id,
                    "user_id": "user_123",
                    "name": "Stale Snapshot",
                    "data": {"topic": "stale"},
                    "tags": ["old"],
                    "created_at": "1999-01-01T00:00:00Z",
                    "updated_at": "2020-01-01T00:00:00Z",
                },
            ),
        ],
    )

    counts = snapshot_store.import_snapshots_from_archive(workspace_file, archive_file, "user_123")
    assert counts.added == 1
    assert counts.updated == 1
    assert counts.skipped == 1

    listed = snapshot_store.list_snapshots(workspace_file, user_id="user_123")
    assert len(listed) == 2
    reloaded_existing = snapshot_store.get_snapshot(workspace_file, existing.id, user_id="user_123")
    assert reloaded_existing.name == "Updated Snapshot"
    assert reloaded_existing.data == {"topic": "updated"}
    assert reloaded_existing.tags == ["final"]
    assert reloaded_existing.created_at == old_updated_at
    assert reloaded_existing.updated_at == "2026-02-01T00:00:00Z"


def test_import_snapshots_from_archive_rejects_other_user(tmp_path):
    workspace_file = tmp_path / "snapshots.json"
    archive_file = tmp_path / "import.tar.gz"
    _write_archive(
        archive_file,
        [
            (
                "bad.json",
                {
                    "id": "snap_bad123",
                    "user_id": "user_456",
                    "name": "Bad Snapshot",
                    "data": {"topic": "secret"},
                    "tags": ["x"],
                    "created_at": "2026-01-02T00:00:00Z",
                    "updated_at": "2026-01-02T00:00:00Z",
                },
            )
        ],
    )

    try:
        snapshot_store.import_snapshots_from_archive(workspace_file, archive_file, "user_123")
        assert False, "Expected PermissionError"
    except PermissionError:
        pass


def test_query_snapshots_filters_and_pages(tmp_path):
    workspace_file = tmp_path / "snapshots.json"
    snapshot_store.create_snapshot(
        workspace_file=workspace_file,
        user_id="user_123",
        name="Alpha Report",
        data={"topic": "a"},
        tags=["team-a"],
    )
    snapshot_store.create_snapshot(
        workspace_file=workspace_file,
        user_id="user_123",
        name="Beta Report",
        data={"topic": "b"},
        tags=["team-b"],
    )
    snapshot_store.create_snapshot(
        workspace_file=workspace_file,
        user_id="user_123",
        name="Gamma Report",
        data={"topic": "c"},
        tags=["team-a", "urgent"],
    )
    snapshot_store.create_snapshot(
        workspace_file=workspace_file,
        user_id="user_999",
        name="Other User Report",
        data={"topic": "x"},
        tags=["team-a"],
    )

    filtered = snapshot_store.query_snapshots(
        workspace_file,
        "user_123",
        filter_expression='name~"Report"',
        limit=2,
        offset=1,
    )
    assert len(filtered) == 2
    assert [row.name for row in filtered] == ["Beta Report", "Gamma Report"]

    tag_filtered = snapshot_store.query_snapshots(
        workspace_file,
        "user_123",
        filter_expression="tags==team-a",
    )
    assert [row.name for row in tag_filtered] == ["Alpha Report", "Gamma Report"]


def test_query_snapshots_rejects_invalid_filter_and_paging(tmp_path):
    workspace_file = tmp_path / "snapshots.json"
    snapshot_store.create_snapshot(
        workspace_file=workspace_file,
        user_id="user_123",
        name="Safe Snapshot",
        data={"topic": "safe"},
        tags=["safe"],
    )

    for bad_filter in (
        "name;DROP TABLE snapshots",
        "data==x",
        "name===x",
    ):
        try:
            snapshot_store.query_snapshots(
                workspace_file,
                "user_123",
                filter_expression=bad_filter,
            )
            assert False, f"Expected ValueError for {bad_filter}"
        except ValueError:
            pass

    for kwargs in ({"limit": -1}, {"limit": 1001}, {"offset": -1}):
        try:
            snapshot_store.query_snapshots(workspace_file, "user_123", **kwargs)
            assert False, f"Expected ValueError for {kwargs}"
        except ValueError:
            pass


def test_resume_payload_round_trip(tmp_path):
    workspace_dir = tmp_path / "workspace"
    payload = {
        "selected_chat_id": "chat_123",
        "selected_model_id": "model_abc",
        "selected_files": ["file_1", "file_2"],
    }

    snapshot_store.save_resume_payload(workspace_dir, payload)
    loaded = snapshot_store.load_resume_payload(workspace_dir)

    assert loaded == payload


def test_load_resume_payload_missing_file_returns_none(tmp_path):
    workspace_dir = tmp_path / "workspace"
    assert snapshot_store.load_resume_payload(workspace_dir) is None


def test_apply_deterministic_snapshot_fingerprints_is_stable(tmp_path):
    rows = [
        snapshot_store.SnapshotRow(
            id="snap_placeholder1",
            user_id="user_123",
            name="A",
            data={"k": 1},
            tags=[],
            created_at="2026-01-01T00:00:00Z",
            updated_at="2026-01-01T00:00:00Z",
        ).validate(),
        snapshot_store.SnapshotRow(
            id="snap_placeholder2",
            user_id="user_456",
            name="B",
            data={"k": 2},
            tags=[],
            created_at="2026-01-01T00:00:00Z",
            updated_at="2026-01-01T00:00:00Z",
        ).validate(),
    ]

    snapshot_store.apply_deterministic_snapshot_fingerprints(
        rows,
        branch="main",
        base_sha="abc123def456",
        step_ids=["step-2", "step-1"],
    )
    first_pass = [row.id for row in rows]

    snapshot_store.apply_deterministic_snapshot_fingerprints(
        rows,
        branch="main",
        base_sha="abc123def456",
        step_ids=["step-1", "step-2"],
    )
    second_pass = [row.id for row in rows]

    assert first_pass == second_pass
    assert first_pass[0].startswith("snap_")
    assert first_pass[1].startswith("snap_")
    assert first_pass[0] != first_pass[1]


def test_apply_deterministic_snapshot_fingerprints_changes_with_inputs(tmp_path):
    row = snapshot_store.SnapshotRow(
        id="snap_placeholder",
        user_id="user_123",
        name="A",
        data={"k": 1},
        tags=[],
        created_at="2026-01-01T00:00:00Z",
        updated_at="2026-01-01T00:00:00Z",
    ).validate()

    snapshot_store.apply_deterministic_snapshot_fingerprints(
        [row],
        branch="main",
        base_sha="abc123def456",
        step_ids=["step-1"],
    )
    id_main = row.id

    snapshot_store.apply_deterministic_snapshot_fingerprints(
        [row],
        branch="feature",
        base_sha="abc123def456",
        step_ids=["step-1"],
    )
    id_feature = row.id

    snapshot_store.apply_deterministic_snapshot_fingerprints(
        [row],
        branch="main",
        base_sha="zzz999",
        step_ids=["step-1"],
    )
    id_sha = row.id

    snapshot_store.apply_deterministic_snapshot_fingerprints(
        [row],
        branch="main",
        base_sha="abc123def456",
        step_ids=["step-2"],
    )
    id_step = row.id

    assert id_main != id_feature
    assert id_main != id_sha
    assert id_main != id_step


def test_bulk_patch_rows_returns_counts_and_is_deterministic(tmp_path):
    workspace_file = tmp_path / "snapshots.json"
    first = snapshot_store.create_snapshot(
        workspace_file=workspace_file,
        user_id="user_123",
        name="First",
        data={"topic": "one"},
        tags=["draft"],
    )
    second = snapshot_store.create_snapshot(
        workspace_file=workspace_file,
        user_id="user_123",
        name="Second",
        data={"topic": "two"},
        tags=["draft"],
    )

    counts = snapshot_store.bulk_patch_rows(
        workspace_file,
        "user_123",
        {"tags": ["final"], "data": {"topic": "patched"}},
    )
    assert counts.matched == 2
    assert counts.changed == 2

    patched = snapshot_store.list_snapshots(workspace_file, "user_123")
    assert [row.tags for row in patched] == [["final"], ["final"]]
    assert [row.data for row in patched] == [{"topic": "patched"}, {"topic": "patched"}]

    second_counts = snapshot_store.bulk_patch_rows(
        workspace_file,
        "user_123",
        {"tags": ["final"], "data": {"topic": "patched"}},
    )
    assert second_counts.matched == 2
    assert second_counts.changed == 0
    assert first.id != second.id


def test_bulk_patch_rows_with_row_id_filter(tmp_path):
    workspace_file = tmp_path / "snapshots.json"
    target = snapshot_store.create_snapshot(
        workspace_file=workspace_file,
        user_id="user_123",
        name="Target",
        data={"topic": "x"},
        tags=["draft"],
    )
    untouched = snapshot_store.create_snapshot(
        workspace_file=workspace_file,
        user_id="user_123",
        name="Untouched",
        data={"topic": "y"},
        tags=["draft"],
    )

    counts = snapshot_store.bulk_patch_rows(
        workspace_file,
        "user_123",
        {"name": "Patched Name"},
        row_ids=[target.id],
    )
    assert counts.matched == 1
    assert counts.changed == 1

    reloaded_target = snapshot_store.get_snapshot(workspace_file, target.id, "user_123")
    reloaded_untouched = snapshot_store.get_snapshot(workspace_file, untouched.id, "user_123")
    assert reloaded_target.name == "Patched Name"
    assert reloaded_untouched.name == "Untouched"
