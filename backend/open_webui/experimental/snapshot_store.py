from __future__ import annotations

from dataclasses import asdict, dataclass, replace
import json
from pathlib import Path
from typing import Any
from uuid import uuid4


@dataclass
class SnapshotRow:
    id: str
    workspace_id: str
    title: str
    content: dict[str, Any]
    created_at: str
    updated_at: str


def load_snapshot_rows(workspace_file: str | Path) -> list[SnapshotRow]:
    path = Path(workspace_file)
    if not path.exists():
        return []

    data = json.loads(path.read_text(encoding="utf-8"))
    return [SnapshotRow(**row) for row in data]


def save_snapshot_rows(workspace_file: str | Path, rows: list[SnapshotRow]) -> None:
    path = Path(workspace_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps([asdict(row) for row in rows], ensure_ascii=False, indent=2),
        encoding="utf-8",
    )


def create_snapshot_row(
    workspace_file: str | Path,
    *,
    workspace_id: str,
    title: str,
    content: dict[str, Any],
    created_at: str,
    updated_at: str,
    snapshot_id: str | None = None,
) -> SnapshotRow:
    rows = load_snapshot_rows(workspace_file)
    row = SnapshotRow(
        id=snapshot_id or str(uuid4()),
        workspace_id=workspace_id,
        title=title,
        content=content,
        created_at=created_at,
        updated_at=updated_at,
    )
    rows.append(row)
    save_snapshot_rows(workspace_file, rows)
    return row


def list_snapshot_rows(workspace_file: str | Path) -> list[SnapshotRow]:
    return load_snapshot_rows(workspace_file)


def get_snapshot_row(workspace_file: str | Path, snapshot_id: str) -> SnapshotRow | None:
    for row in load_snapshot_rows(workspace_file):
        if row.id == snapshot_id:
            return row
    return None


def update_snapshot_row(
    workspace_file: str | Path,
    snapshot_id: str,
    *,
    title: str | None = None,
    content: dict[str, Any] | None = None,
    updated_at: str | None = None,
) -> SnapshotRow | None:
    rows = load_snapshot_rows(workspace_file)
    for index, row in enumerate(rows):
        if row.id != snapshot_id:
            continue
        updated_row = replace(
            row,
            title=title if title is not None else row.title,
            content=content if content is not None else row.content,
            updated_at=updated_at if updated_at is not None else row.updated_at,
        )
        rows[index] = updated_row
        save_snapshot_rows(workspace_file, rows)
        return updated_row
    return None
