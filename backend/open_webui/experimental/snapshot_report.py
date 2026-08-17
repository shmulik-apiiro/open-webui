from __future__ import annotations

from html import escape
from typing import Any

from open_webui.experimental.snapshot_store import SnapshotRow


def _render_metadata_list(metadata: dict[str, Any] | None) -> str:
    if not metadata:
        return "<p class=\"empty\">No metadata provided.</p>"

    items = "".join(
        f"<li><strong>{escape(str(key))}</strong>: {escape(str(value))}</li>"
        for key, value in metadata.items()
    )
    return f"<ul>{items}</ul>"


def build_snapshot_html_report(
    rows: list[SnapshotRow],
    *,
    title: str,
    notes: str | None = None,
    metadata: dict[str, Any] | None = None,
) -> str:
    safe_title = escape(title)
    safe_notes = escape(notes) if notes else ""
    summary = (
        f"<p>Total snapshots: <strong>{len(rows)}</strong></p>"
        f"<p>With notes: <strong>{'yes' if notes else 'no'}</strong></p>"
    )

    row_entries = "".join(
        (
            "<article class=\"snapshot-row\">"
            f"<h3>{escape(row.title)}</h3>"
            "<dl>"
            f"<dt>ID</dt><dd>{escape(row.id)}</dd>"
            f"<dt>Workspace</dt><dd>{escape(row.workspace_id)}</dd>"
            f"<dt>Created</dt><dd>{escape(row.created_at)}</dd>"
            f"<dt>Updated</dt><dd>{escape(row.updated_at)}</dd>"
            "</dl>"
            f"<pre>{escape(str(row.content))}</pre>"
            "</article>"
        )
        for row in rows
    )

    if not row_entries:
        row_entries = "<p class=\"empty\">No snapshot rows available.</p>"

    return (
        "<!doctype html>"
        "<html lang=\"en\">"
        "<head>"
        "<meta charset=\"utf-8\"/>"
        f"<title>{safe_title}</title>"
        "</head>"
        "<body>"
        f"<h1>{safe_title}</h1>"
        f"{f'<p>{safe_notes}</p>' if safe_notes else ''}"
        "<section id=\"summary\">"
        "<h2>Summary</h2>"
        f"{summary}"
        "</section>"
        "<section id=\"metadata\">"
        "<h2>Metadata</h2>"
        f"{_render_metadata_list(metadata)}"
        "</section>"
        "<section id=\"rows\">"
        "<h2>Snapshot Rows</h2>"
        f"{row_entries}"
        "</section>"
        "</body>"
        "</html>"
    )
