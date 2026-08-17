from __future__ import annotations

from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
import json
import socket

from open_webui.experimental.snapshot_store import SnapshotRow


def fetch_snapshot_preview_rows(
    url: str, *, timeout: float = 5.0
) -> list[dict[str, Any]]:
    request = Request(url, headers={"Accept": "application/json"})

    try:
        with urlopen(request, timeout=timeout) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except (HTTPError, URLError, TimeoutError, socket.timeout) as exc:
        raise RuntimeError(f"Failed to fetch snapshot preview from {url}") from exc

    items: list[dict[str, Any]]
    if isinstance(payload, list):
        items = payload
    elif isinstance(payload, dict):
        if isinstance(payload.get("rows"), list):
            items = payload["rows"]
        else:
            items = [payload]
    else:
        raise ValueError("Snapshot preview payload must be an object or list")

    return [map_snapshot_preview_row(item) for item in items if isinstance(item, dict)]


def map_snapshot_preview_row(remote: dict[str, Any]) -> dict[str, Any]:
    snapshot_id = _pick(remote, "id", "snapshot_id")
    workspace_id = _pick(remote, "workspace_id", "workspaceId")
    if not snapshot_id or not workspace_id:
        raise ValueError("Snapshot preview row missing required id/workspace_id")

    return {
        "id": str(snapshot_id),
        "workspace_id": str(workspace_id),
        "title": str(_pick(remote, "title", default="")),
        "content": _pick(remote, "content", "preview", "data", default={})
        if isinstance(_pick(remote, "content", "preview", "data", default={}), dict)
        else {},
        "created_at": str(_pick(remote, "created_at", "createdAt", default="")),
        "updated_at": str(_pick(remote, "updated_at", "updatedAt", default="")),
    }


def merge_preview_rows(
    existing_rows: list[SnapshotRow], preview_rows: list[dict[str, Any]]
) -> list[SnapshotRow]:
    rows_by_id = {row.id: row for row in existing_rows}
    for preview in preview_rows:
        rows_by_id[preview["id"]] = SnapshotRow(**preview)
    return list(rows_by_id.values())


def _pick(source: dict[str, Any], *keys: str, default: Any = None) -> Any:
    for key in keys:
        if key in source:
            return source[key]
    return default
