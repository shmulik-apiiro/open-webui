import html
import json
import logging
import re
from typing import Any

log = logging.getLogger(__name__)

_SAFE_TEXT_RE = re.compile(r"[\x00-\x1f\x7f]")
_PII_KEYS = {"email", "phone", "ssn", "address", "name", "full_name"}


def _sanitize_for_log(value: str) -> str:
    return _SAFE_TEXT_RE.sub("", value)


def _safe_text(value: Any) -> str:
    return html.escape(str(value), quote=True)


def _redact_pii(value: Any) -> Any:
    if isinstance(value, dict):
        redacted: dict[str, Any] = {}
        for key, item in value.items():
            if str(key).lower() in _PII_KEYS:
                redacted[key] = "***"
            else:
                redacted[key] = _redact_pii(item)
        return redacted
    if isinstance(value, list):
        return [_redact_pii(item) for item in value]
    return value


def _normalize_row(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": row.get("id", ""),
        "name": row.get("name", ""),
        "tags": row.get("tags", []),
        "created_at": row.get("created_at", ""),
        "updated_at": row.get("updated_at", ""),
        "data": _redact_pii(row.get("data", {})),
    }


def build_snapshot_report_html(
    rows: list[dict[str, Any]],
    title: str,
    notes: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> str:
    safe_title = _safe_text(title)
    safe_notes = _safe_text(notes or "")
    safe_metadata = _redact_pii(metadata or {})
    normalized_rows = [_normalize_row(row) for row in rows]

    log.info(
        "Building snapshot report HTML",
        extra={
            "title": _sanitize_for_log(str(title)),
            "row_count": len(normalized_rows),
        },
    )

    summary_html = (
        '<section id="summary">'
        "<h2>Summary</h2>"
        f"<p>Total snapshots: {_safe_text(len(normalized_rows))}</p>"
        f"<p>{safe_notes}</p>"
        "</section>"
    )

    metadata_items = "".join(
        f"<li><strong>{_safe_text(key)}:</strong> {_safe_text(json.dumps(value, ensure_ascii=False, sort_keys=True) if isinstance(value, (dict, list)) else value)}</li>"
        for key, value in safe_metadata.items()
    )
    metadata_html = (
        '<section id="metadata"><h2>Metadata</h2><ul>'
        + metadata_items
        + "</ul></section>"
    )

    rows_html = "".join(
        (
            '<article class="snapshot-row">'
            f"<h3>{_safe_text(row['name'])}</h3>"
            f"<p><strong>ID:</strong> {_safe_text(row['id'])}</p>"
            f"<p><strong>Created:</strong> {_safe_text(row['created_at'])}</p>"
            f"<p><strong>Updated:</strong> {_safe_text(row['updated_at'])}</p>"
            f"<p><strong>Tags:</strong> {_safe_text(', '.join(str(tag) for tag in row['tags']))}</p>"
            f"<pre>{_safe_text(json.dumps(row['data'], ensure_ascii=False, sort_keys=True, indent=2))}</pre>"
            "</article>"
        )
        for row in normalized_rows
    )
    entries_html = f'<section id="entries"><h2>Snapshots</h2>{rows_html}</section>'

    return (
        "<!doctype html>"
        "<html><head><meta charset='utf-8'><title>"
        + safe_title
        + "</title></head><body>"
        + f"<h1>{safe_title}</h1>"
        + summary_html
        + metadata_html
        + entries_html
        + "</body></html>"
    )
