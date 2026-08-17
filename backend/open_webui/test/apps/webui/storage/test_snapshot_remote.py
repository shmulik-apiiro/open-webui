from open_webui.experimental import snapshot_remote


class _FakeResponse:
    def __init__(self, payload, content=b"{}"):
        self._payload = payload
        self.content = content

    def raise_for_status(self):
        return None

    def json(self):
        return self._payload


class _FakeSession:
    def __init__(self, response):
        self._response = response

    def mount(self, *_args, **_kwargs):
        return None

    def get(self, *_args, **_kwargs):
        return self._response

    def close(self):
        return None


def test_fetch_snapshot_preview_row_success_and_redaction(monkeypatch):
    monkeypatch.setattr(snapshot_remote, "_resolve_and_validate_host", lambda _host: "93.184.216.34")
    payload = {
        "id": "snap_remote_1",
        "name": "Remote Snapshot",
        "data": {"email": "person@example.com", "topic": "safe"},
        "tags": ["preview"],
        "created_at": "2026-08-17T10:00:00Z",
        "updated_at": "2026-08-17T10:05:00Z",
    }
    monkeypatch.setattr(snapshot_remote.requests, "Session", lambda: _FakeSession(_FakeResponse(payload)))

    row = snapshot_remote.fetch_snapshot_preview_row("https://example.com/preview", "user_123")
    assert row == {
        "id": "snap_remote_1",
        "user_id": "user_123",
        "name": "Remote Snapshot",
        "data": {"email": "***", "topic": "safe"},
        "tags": ["preview"],
        "created_at": "2026-08-17T10:00:00Z",
        "updated_at": "2026-08-17T10:05:00Z",
    }


def test_fetch_snapshot_preview_row_merge_ready_defaults(monkeypatch):
    monkeypatch.setattr(snapshot_remote, "_resolve_and_validate_host", lambda _host: "93.184.216.34")
    payload = {
        "id": "snap_remote_2",
        "name": "  Preview Name  ",
        "data": {"topic": "merge"},
    }
    monkeypatch.setattr(snapshot_remote.requests, "Session", lambda: _FakeSession(_FakeResponse(payload)))

    row = snapshot_remote.fetch_snapshot_preview_row("https://example.com/preview", "user_abc")
    assert row["id"] == "snap_remote_2"
    assert row["user_id"] == "user_abc"
    assert row["name"] == "Preview Name"
    assert row["data"] == {"topic": "merge"}
    assert row["tags"] == []
    assert row["created_at"] == ""
    assert row["updated_at"] == ""
