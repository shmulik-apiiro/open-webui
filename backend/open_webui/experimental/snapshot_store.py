import json
import logging
import re
import tarfile
import hmac
from base64 import urlsafe_b64encode
from collections.abc import Callable
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

log = logging.getLogger(__name__)

_ID_PATTERN = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$")
_USER_ID_PATTERN = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._@:-]{0,127}$")
_PII_KEYS = {"email", "phone", "ssn", "address", "name", "full_name"}
_SAFE_FILTER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*\s*(==|!=|>=|<=|>|<|~)\s*(.+)$")


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _sanitize_for_log(value: str) -> str:
    return "".join(ch for ch in value if ch >= " " and ch not in "\x7f")


def _validate_identifier(value: str, field_name: str, pattern: re.Pattern[str], max_len: int) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{field_name} must be a string")
    if len(value) == 0 or len(value) > max_len:
        raise ValueError(f"{field_name} length is invalid")
    if not pattern.fullmatch(value):
        raise ValueError(f"{field_name} contains invalid characters")
    return value


def _validate_tags(tags: list[str]) -> list[str]:
    if not isinstance(tags, list):
        raise ValueError("tags must be a list of strings")
    validated: list[str] = []
    for tag in tags:
        if not isinstance(tag, str):
            raise ValueError("tag must be a string")
        if not tag or len(tag) > 64:
            raise ValueError("tag length is invalid")
        if not _ID_PATTERN.fullmatch(tag):
            raise ValueError("tag contains invalid characters")
        validated.append(tag)
    return validated


def _validate_data(data: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(data, dict):
        raise ValueError("data must be an object")
    try:
        serialized = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    except (TypeError, ValueError) as exc:
        raise ValueError("data must be JSON-serializable") from exc
    if len(serialized) > 200_000:
        raise ValueError("data payload is too large")
    return data


def _validate_iso_timestamp(value: str, field_name: str) -> str:
    if not isinstance(value, str) or len(value) > 64:
        raise ValueError(f"{field_name} must be an ISO timestamp string")
    timestamp = value.replace("Z", "+00:00")
    try:
        datetime.fromisoformat(timestamp)
    except ValueError as exc:
        raise ValueError(f"{field_name} must be a valid ISO timestamp") from exc
    return value


def _parse_filter_expression(filter_expression: str) -> tuple[str, str, str]:
    if not isinstance(filter_expression, str):
        raise ValueError("filter expression must be a string")
    expression = filter_expression.strip()
    if not expression:
        raise ValueError("filter expression must not be empty")
    if len(expression) > 512:
        raise ValueError("filter expression is too long")
    match = _SAFE_FILTER_PATTERN.fullmatch(expression)
    if match is None:
        raise ValueError("filter expression format is invalid")
    field_name = match.group(1)
    operator = match.group(2)
    raw_value = match.group(3).strip()
    if raw_value.startswith(("'", '"')) and raw_value.endswith(("'", '"')) and len(raw_value) >= 2:
        raw_value = raw_value[1:-1]
    if len(raw_value) > 256:
        raise ValueError("filter value is too long")
    return field_name, operator, raw_value


def _build_filter_predicate(filter_expression: str) -> Callable[[SnapshotRow], bool]:
    field_name, operator, raw_value = _parse_filter_expression(filter_expression)
    allowed_fields = {"id", "user_id", "name", "created_at", "updated_at", "tags"}
    if field_name not in allowed_fields:
        raise ValueError("filter field is not allowed")

    def _predicate(row: SnapshotRow) -> bool:
        value: Any = getattr(row, field_name)
        if field_name == "tags":
            if operator == "==":
                return raw_value in value
            if operator == "!=":
                return raw_value not in value
            if operator == "~":
                return any(raw_value in tag for tag in value)
            raise ValueError("operator is not supported for tags")

        if not isinstance(value, str):
            raise ValueError("field value is not comparable")
        if operator == "==":
            return value == raw_value
        if operator == "!=":
            return value != raw_value
        if operator == ">":
            return value > raw_value
        if operator == "<":
            return value < raw_value
        if operator == ">=":
            return value >= raw_value
        if operator == "<=":
            return value <= raw_value
        if operator == "~":
            return raw_value in value
        raise ValueError("operator is not supported")

    return _predicate


@dataclass(slots=True)
class SnapshotRow:
    id: str
    user_id: str
    name: str
    data: dict[str, Any]
    tags: list[str]
    created_at: str
    updated_at: str

    def validate(self) -> "SnapshotRow":
        self.id = _validate_identifier(self.id, "id", _ID_PATTERN, 64)
        self.user_id = _validate_identifier(self.user_id, "user_id", _USER_ID_PATTERN, 128)
        if not isinstance(self.name, str):
            raise ValueError("name must be a string")
        if not self.name or len(self.name) > 256:
            raise ValueError("name length is invalid")
        self.name = self.name.strip()
        self.data = _validate_data(self.data)
        self.tags = _validate_tags(self.tags)
        self.created_at = _validate_iso_timestamp(self.created_at, "created_at")
        self.updated_at = _validate_iso_timestamp(self.updated_at, "updated_at")
        return self

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "SnapshotRow":
        if not isinstance(payload, dict):
            raise ValueError("snapshot row must be an object")
        return cls(
            id=payload.get("id", ""),
            user_id=payload.get("user_id", ""),
            name=payload.get("name", ""),
            data=payload.get("data", {}),
            tags=payload.get("tags", []),
            created_at=payload.get("created_at", ""),
            updated_at=payload.get("updated_at", ""),
        ).validate()


def _redact_pii(data: dict[str, Any]) -> dict[str, Any]:
    redacted: dict[str, Any] = {}
    for key, value in data.items():
        if key.lower() in _PII_KEYS:
            redacted[key] = "***"
        else:
            redacted[key] = value
    return redacted


def _read_rows(workspace_file: str | Path) -> list[SnapshotRow]:
    path = Path(workspace_file)
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8") as f:
        loaded = json.load(f)
    if not isinstance(loaded, list):
        raise ValueError("snapshot workspace must contain a list")
    return [SnapshotRow.from_dict(item) for item in loaded]


def _write_rows(workspace_file: str | Path, rows: list[SnapshotRow]) -> None:
    path = Path(workspace_file)
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = [row.validate().to_dict() for row in rows]
    with path.open("w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2, sort_keys=True)


def apply_deterministic_snapshot_fingerprints(
    rows: list[SnapshotRow], *, branch: str, base_sha: str, step_ids: list[str]
) -> None:
    branch = _validate_identifier(branch, "branch", _ID_PATTERN, 64)
    base_sha = _validate_identifier(base_sha, "base_sha", _ID_PATTERN, 64)
    canonical_steps = [_validate_identifier(step_id, "step_id", _ID_PATTERN, 64) for step_id in step_ids]
    canonical_steps.sort()
    context = f"{branch}\n{base_sha}\n{','.join(canonical_steps)}".encode("utf-8")
    for row in rows:
        row.id = "snap_" + urlsafe_b64encode(hmac.digest(context, row.user_id.encode("utf-8"), "sha256"))[
            :24
        ].decode("ascii").rstrip("=")


def _resume_payload_file(workspace_dir: str | Path) -> Path:
    return Path(workspace_dir) / "resume_payload.json"


def save_resume_payload(workspace_dir: str | Path, payload: dict[str, Any]) -> None:
    if not isinstance(payload, dict):
        raise ValueError("payload must be an object")
    validated_payload = _validate_data(payload)
    path = _resume_payload_file(workspace_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        json.dump(validated_payload, f, ensure_ascii=False, indent=2, sort_keys=True)
    path.chmod(0o600)
    log.info("Saved resume payload", extra={"workspace_dir": _sanitize_for_log(str(path.parent))})


def load_resume_payload(workspace_dir: str | Path) -> dict[str, Any] | None:
    path = _resume_payload_file(workspace_dir)
    if not path.exists():
        return None
    with path.open("r", encoding="utf-8") as f:
        payload = json.load(f)
    if not isinstance(payload, dict):
        raise ValueError("resume payload must be an object")
    return _validate_data(payload)


def create_snapshot(
    workspace_file: str | Path,
    user_id: str,
    name: str,
    data: dict[str, Any],
    tags: list[str] | None = None,
) -> SnapshotRow:
    now = _utc_now_iso()
    row = SnapshotRow(
        id=f"snap_{uuid4().hex[:24]}",
        user_id=user_id,
        name=name,
        data=data,
        tags=tags or [],
        created_at=now,
        updated_at=now,
    ).validate()
    rows = _read_rows(workspace_file)
    rows.append(row)
    _write_rows(workspace_file, rows)
    log.info("Created snapshot", extra={"snapshot_id": row.id, "user_id": _sanitize_for_log(user_id)})
    return row


def list_snapshots(workspace_file: str | Path, user_id: str) -> list[SnapshotRow]:
    user_id = _validate_identifier(user_id, "user_id", _USER_ID_PATTERN, 128)
    rows = _read_rows(workspace_file)
    return [row for row in rows if row.user_id == user_id]


def query_snapshots(
    workspace_file: str | Path,
    user_id: str,
    *,
    filter_expression: str | None = None,
    limit: int | None = None,
    offset: int = 0,
) -> list[SnapshotRow]:
    user_id = _validate_identifier(user_id, "user_id", _USER_ID_PATTERN, 128)
    if limit is not None:
        if not isinstance(limit, int):
            raise ValueError("limit must be an integer")
        if limit < 0 or limit > 1000:
            raise ValueError("limit is out of range")
    if not isinstance(offset, int):
        raise ValueError("offset must be an integer")
    if offset < 0:
        raise ValueError("offset must be non-negative")

    rows = [row for row in _read_rows(workspace_file) if row.user_id == user_id]
    if filter_expression is not None:
        predicate = _build_filter_predicate(filter_expression)
        rows = [row for row in rows if predicate(row)]
    if offset:
        rows = rows[offset:]
    if limit is not None:
        rows = rows[:limit]
    return rows


def get_snapshot(workspace_file: str | Path, snapshot_id: str, user_id: str) -> SnapshotRow:
    snapshot_id = _validate_identifier(snapshot_id, "snapshot_id", _ID_PATTERN, 64)
    user_id = _validate_identifier(user_id, "user_id", _USER_ID_PATTERN, 128)
    for row in _read_rows(workspace_file):
        if row.id == snapshot_id:
            if row.user_id != user_id:
                raise PermissionError("snapshot does not belong to user")
            return row
    raise KeyError("snapshot not found")


def update_snapshot(
    workspace_file: str | Path,
    snapshot_id: str,
    user_id: str,
    *,
    name: str | None = None,
    data: dict[str, Any] | None = None,
    tags: list[str] | None = None,
) -> SnapshotRow:
    snapshot_id = _validate_identifier(snapshot_id, "snapshot_id", _ID_PATTERN, 64)
    user_id = _validate_identifier(user_id, "user_id", _USER_ID_PATTERN, 128)

    rows = _read_rows(workspace_file)
    for index, row in enumerate(rows):
        if row.id != snapshot_id:
            continue
        if row.user_id != user_id:
            raise PermissionError("snapshot does not belong to user")
        if name is not None:
            row.name = name
        if data is not None:
            row.data = data
        if tags is not None:
            row.tags = tags
        row.updated_at = _utc_now_iso()
        row.validate()
        rows[index] = row
        _write_rows(workspace_file, rows)
        log.info(
            "Updated snapshot",
            extra={
                "snapshot_id": row.id,
                "user_id": _sanitize_for_log(user_id),
                "data": _redact_pii(row.data),
            },
        )
        return row
    raise KeyError("snapshot not found")


@dataclass(slots=True)
class SnapshotImportCounts:
    added: int
    updated: int
    skipped: int


@dataclass(slots=True)
class SnapshotBulkPatchCounts:
    matched: int
    changed: int


def bulk_patch_rows(
    workspace_file: str | Path,
    user_id: str,
    patch_payload: dict[str, Any],
    *,
    row_ids: list[str] | None = None,
) -> SnapshotBulkPatchCounts:
    user_id = _validate_identifier(user_id, "user_id", _USER_ID_PATTERN, 128)
    if not isinstance(patch_payload, dict):
        raise ValueError("patch payload must be an object")
    if not patch_payload:
        raise ValueError("patch payload must not be empty")
    if len(patch_payload) > 8:
        raise ValueError("patch payload contains too many fields")

    allowed_patch_fields = {"name", "data", "tags"}
    unknown_fields = set(patch_payload.keys()) - allowed_patch_fields
    if unknown_fields:
        raise ValueError("patch payload contains unsupported fields")

    patch: dict[str, Any] = {}
    if "name" in patch_payload:
        name = patch_payload["name"]
        if not isinstance(name, str):
            raise ValueError("name must be a string")
        if not name.strip() or len(name.strip()) > 256:
            raise ValueError("name length is invalid")
        patch["name"] = name
    if "data" in patch_payload:
        patch["data"] = _validate_data(patch_payload["data"])
    if "tags" in patch_payload:
        patch["tags"] = _validate_tags(patch_payload["tags"])

    if row_ids is not None:
        if not isinstance(row_ids, list):
            raise ValueError("row_ids must be a list of identifiers")
        if len(row_ids) > 1000:
            raise ValueError("row_ids contains too many values")
        if len(set(row_ids)) != len(row_ids):
            raise ValueError("row_ids must not contain duplicates")
        validated_row_ids = {
            _validate_identifier(row_id, "row_id", _ID_PATTERN, 64) for row_id in row_ids
        }
    else:
        validated_row_ids = None

    rows = _read_rows(workspace_file)
    changed = 0
    matched = 0
    now = _utc_now_iso()
    for idx, row in enumerate(rows):
        if row.user_id != user_id:
            continue
        if validated_row_ids is not None and row.id not in validated_row_ids:
            continue
        matched += 1

        original = row.to_dict()
        if "name" in patch:
            row.name = patch["name"]
        if "data" in patch:
            row.data = patch["data"]
        if "tags" in patch:
            row.tags = patch["tags"]
        if row.to_dict() != original:
            row.updated_at = now
            changed += 1
        row.validate()
        rows[idx] = row

    _write_rows(workspace_file, rows)
    log.info(
        "Patched snapshot rows",
        extra={
            "user_id": _sanitize_for_log(user_id),
            "matched": matched,
            "changed": changed,
        },
    )
    return SnapshotBulkPatchCounts(matched=matched, changed=changed)


def import_snapshots_from_archive(
    workspace_file: str | Path, archive_file: str | Path, user_id: str
) -> SnapshotImportCounts:
    user_id = _validate_identifier(user_id, "user_id", _USER_ID_PATTERN, 128)
    rows = _read_rows(workspace_file)
    row_index = {row.id: idx for idx, row in enumerate(rows)}
    counts = SnapshotImportCounts(added=0, updated=0, skipped=0)

    with tarfile.open(archive_file, mode="r:gz") as archive:
        for member in archive.getmembers():
            if not member.isfile() or not member.name.endswith(".json"):
                continue

            extracted = archive.extractfile(member)
            if extracted is None:
                counts.skipped += 1
                continue

            payload = json.load(extracted)
            if not isinstance(payload, dict):
                raise ValueError("snapshot row must be an object")
            incoming = SnapshotRow.from_dict(payload)

            if incoming.user_id != user_id:
                raise PermissionError("snapshot does not belong to user")

            existing_idx = row_index.get(incoming.id)
            if existing_idx is None:
                rows.append(incoming)
                row_index[incoming.id] = len(rows) - 1
                counts.added += 1
                continue

            existing = rows[existing_idx]
            if incoming.updated_at <= existing.updated_at:
                counts.skipped += 1
                continue

            incoming.created_at = existing.created_at
            rows[existing_idx] = incoming
            counts.updated += 1

    _write_rows(workspace_file, rows)
    log.info(
        "Imported snapshots from archive",
        extra={
            "user_id": _sanitize_for_log(user_id),
            "added": counts.added,
            "updated": counts.updated,
            "skipped": counts.skipped,
        },
    )
    return counts
