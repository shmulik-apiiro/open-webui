from open_webui.experimental.snapshot_report import build_snapshot_report_html


def test_build_snapshot_report_html_renders_sections_and_markers():
    html = build_snapshot_report_html(
        rows=[
            {
                "id": "snap_1",
                "name": "First",
                "data": {"topic": "alpha"},
                "tags": ["draft"],
                "created_at": "2026-08-17T10:00:00Z",
                "updated_at": "2026-08-17T10:05:00Z",
            }
        ],
        title="Snapshot Report",
        notes="Nightly export",
        metadata={"source": "scheduler", "batch": 3},
    )

    assert "<section id=\"summary\">" in html
    assert "<section id=\"metadata\">" in html
    assert "<section id=\"entries\">" in html
    assert "Snapshot Report" in html
    assert "Total snapshots: 1" in html
    assert "Nightly export" in html
    assert "scheduler" in html
    assert "snap_1" in html
    assert "First" in html
    assert "alpha" in html


def test_build_snapshot_report_html_escapes_and_redacts_dynamic_content():
    html = build_snapshot_report_html(
        rows=[
            {
                "id": "snap_<script>",
                "name": "<img src=x onerror=alert(1)>",
                "data": {"email": "person@example.com", "safe": "<b>ok</b>"},
                "tags": ["<b>tag</b>"],
                "created_at": "2026-08-17T10:00:00Z",
                "updated_at": "2026-08-17T10:05:00Z",
            }
        ],
        title="<script>alert(1)</script>",
        notes="<svg onload=alert(1)>",
        metadata={"owner_email": "owner@example.com", "nested": {"name": "Jane Doe"}},
    )

    assert "<script>alert(1)</script>" not in html
    assert "<img src=x onerror=alert(1)>" not in html
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in html
    assert "&lt;img src=x onerror=alert(1)&gt;" in html
    assert "person@example.com" not in html
    assert "owner@example.com" not in html
    assert "Jane Doe" not in html
    assert "***" in html
