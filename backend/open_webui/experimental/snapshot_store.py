from __future__ import annotations

from dataclasses import asdict, dataclass, replace
import hashlib
import json
from pathlib import Path
import tarfile
from typing import Any
from uuid import uuid4

RESUME_PAYLOAD_FILE_NAME = "resume_payload.json"


@dataclass
class SnapshotRow:
    id: str
    workspace_id: str
    title: str
    content: dict[str, Any]
    created_at: str
    updated_at: str


@dataclass
class SnapshotImportSummary:
    added: int = 0
    updated: int = 0
    skipped: int = 0


@dataclass
class SnapshotBulkPatchSummary:
    before_count: int = 0
    after_count: int = 0


def update_snapshot_row_fingerprints(
    rows: list[SnapshotRow], *, branch: str, base_sha: str, step_ids: list[str]
) -> None:
    serialized_step_ids = json.dumps(step_ids, ensure_ascii=False, separators=(",", ":"))
    digest_source = f"{branch}\n{base_sha}\n{serialized_step_ids}"
    fingerprint = hashlib.sha256(digest_source.encode("utf-8")).hexdigest()
    for index, row in enumerate(rows):
        rows[index] = replace(row, id=fingerprint)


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


def save_resume_payload(workspace_dir: str | Path, payload: dict[str, Any]) -> None:
    path = Path(workspace_dir) / RESUME_PAYLOAD_FILE_NAME
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )


def load_resume_payload(workspace_dir: str | Path) -> dict[str, Any] | None:
    path = Path(workspace_dir) / RESUME_PAYLOAD_FILE_NAME
    if not path.exists():
        return None

    return json.loads(path.read_text(encoding="utf-8"))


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


def query_snapshot_rows(
    workspace_file: str | Path,
    *,
    filter_expression: str,
    limit: int | None = None,
    offset: int = 0,
) -> list[SnapshotRow]:
    filtered_rows = [
        row
        for row in load_snapshot_rows(workspace_file)
        if filter_expression in json.dumps(asdict(row), ensure_ascii=False)
    ]
    if offset < 0:
        offset = 0
    if limit is not None and limit < 0:
        limit = 0
    if limit is None:
        return filtered_rows[offset:]
    return filtered_rows[offset : offset + limit]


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


def bulk_patch_rows(
    workspace_file: str | Path,
    *,
    patch: dict[str, Any],
    row_ids: list[str] | None = None,
) -> SnapshotBulkPatchSummary:
    rows = load_snapshot_rows(workspace_file)
    before_count = 0
    after_count = 0

    allowed_fields = {"workspace_id", "title", "content", "created_at", "updated_at"}
    patch_payload = {key: value for key, value in patch.items() if key in allowed_fields}
    if not patch_payload:
        return SnapshotBulkPatchSummary(before_count=0, after_count=0)

    filtered_row_ids = set(row_ids) if row_ids is not None else None
    updated_rows = rows[:]
    for index, row in enumerate(rows):
        if filtered_row_ids is not None and row.id not in filtered_row_ids:
            continue

        row_has_change = False
        replacements: dict[str, Any] = {}
        for field, value in patch_payload.items():
            if getattr(row, field) != value:
                row_has_change = True
            replacements[field] = value

        if not row_has_change:
            continue

        before_count += 1
        updated_row = replace(row, **replacements)
        if updated_row != row:
            after_count += 1
        updated_rows[index] = updated_row

    if after_count:
        save_snapshot_rows(workspace_file, updated_rows)
    return SnapshotBulkPatchSummary(before_count=before_count, after_count=after_count)


def import_snapshot_rows_from_archive(
    workspace_file: str | Path, archive_file: str | Path
) -> SnapshotImportSummary:
    existing_rows = load_snapshot_rows(workspace_file)
    rows_by_id = {row.id: row for row in existing_rows}
    summary = SnapshotImportSummary()

    with tarfile.open(Path(archive_file), mode="r:gz") as archive:
        for member in archive.getmembers():
            if not member.isfile() or not member.name.endswith(".json"):
                continue

            extracted = archive.extractfile(member)
            if extracted is None:
                continue

            imported_payload = json.loads(extracted.read().decode("utf-8"))
            imported_rows = (
                imported_payload
                if isinstance(imported_payload, list)
                else [imported_payload]
            )

            for row_data in imported_rows:
                imported_row = SnapshotRow(**row_data)
                existing_row = rows_by_id.get(imported_row.id)
                if existing_row is None:
                    rows_by_id[imported_row.id] = imported_row
                    summary.added += 1
                    continue

                if existing_row == imported_row:
                    summary.skipped += 1
                    continue

                rows_by_id[imported_row.id] = imported_row
                summary.updated += 1

    save_snapshot_rows(workspace_file, list(rows_by_id.values()))
    return summary
