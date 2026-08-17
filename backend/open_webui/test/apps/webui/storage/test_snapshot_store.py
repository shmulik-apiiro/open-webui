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
