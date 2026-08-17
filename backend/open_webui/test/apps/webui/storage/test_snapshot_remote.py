from __future__ import annotations

import io
import json
from urllib.error import URLError

import pytest

from open_webui.experimental.snapshot_remote import (
    fetch_snapshot_preview_rows,
    merge_preview_rows,
)
from open_webui.experimental.snapshot_store import SnapshotRow


class _FakeResponse:
    def __init__(self, payload: object):
        self._raw = io.BytesIO(json.dumps(payload).encode("utf-8"))

    def read(self) -> bytes:
        return self._raw.read()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return None


def test_fetch_snapshot_preview_rows_success(monkeypatch):
    payload = {
        "rows": [
            {
                "id": "snapshot-1",
                "workspaceId": "workspace-1",
                "title": "Remote preview",
                "preview": {"message": "hello"},
                "createdAt": "2026-08-17T10:00:00Z",
                "updatedAt": "2026-08-17T10:05:00Z",
            }
        ]
    }

    monkeypatch.setattr(
        "open_webui.experimental.snapshot_remote.urlopen",
        lambda req, timeout: _FakeResponse(payload),
    )

    rows = fetch_snapshot_preview_rows("https://example.com/snapshots", timeout=1.5)

    assert rows == [
        {
            "id": "snapshot-1",
            "workspace_id": "workspace-1",
            "title": "Remote preview",
            "content": {"message": "hello"},
            "created_at": "2026-08-17T10:00:00Z",
            "updated_at": "2026-08-17T10:05:00Z",
        }
    ]


def test_fetch_snapshot_preview_rows_timeout(monkeypatch):
    def _raise_timeout(req, timeout):
        raise URLError("timed out")

    monkeypatch.setattr("open_webui.experimental.snapshot_remote.urlopen", _raise_timeout)

    with pytest.raises(RuntimeError, match="Failed to fetch snapshot preview"):
        fetch_snapshot_preview_rows("https://example.com/snapshots", timeout=0.01)


def test_merge_preview_rows_is_merge_ready():
    existing = [
        SnapshotRow(
            id="snapshot-1",
            workspace_id="workspace-1",
            title="Old title",
            content={"old": True},
            created_at="2026-08-17T10:00:00Z",
            updated_at="2026-08-17T10:00:00Z",
        )
    ]
    previews = [
        {
            "id": "snapshot-1",
            "workspace_id": "workspace-1",
            "title": "New title",
            "content": {"old": False},
            "created_at": "2026-08-17T10:00:00Z",
            "updated_at": "2026-08-17T11:00:00Z",
        },
        {
            "id": "snapshot-2",
            "workspace_id": "workspace-1",
            "title": "Brand new",
            "content": {"new": True},
            "created_at": "2026-08-17T12:00:00Z",
            "updated_at": "2026-08-17T12:00:00Z",
        },
    ]

    merged = merge_preview_rows(existing, previews)
    merged_by_id = {row.id: row for row in merged}

    assert len(merged) == 2
    assert merged_by_id["snapshot-1"].title == "New title"
    assert merged_by_id["snapshot-1"].content == {"old": False}
    assert merged_by_id["snapshot-2"].title == "Brand new"
