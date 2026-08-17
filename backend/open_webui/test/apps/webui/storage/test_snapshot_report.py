from open_webui.experimental.snapshot_report import build_snapshot_html_report
from open_webui.experimental.snapshot_store import SnapshotRow


def test_build_snapshot_html_report_renders_sections_and_markers():
    rows = [
        SnapshotRow(
            id="snapshot-1",
            workspace_id="workspace-1",
            title="First row",
            content={"message": "hello"},
            created_at="2026-08-17T10:00:00Z",
            updated_at="2026-08-17T10:05:00Z",
        ),
        SnapshotRow(
            id="snapshot-2",
            workspace_id="workspace-1",
            title="Second row",
            content={"message": "world"},
            created_at="2026-08-17T11:00:00Z",
            updated_at="2026-08-17T11:05:00Z",
        ),
    ]

    report = build_snapshot_html_report(
        rows,
        title="Snapshot Export",
        notes="Generated for audit",
        metadata={"environment": "test", "owner": "webui"},
    )

    assert "<section id=\"summary\">" in report
    assert "<section id=\"metadata\">" in report
    assert "<section id=\"rows\">" in report
    assert "Snapshot Export" in report
    assert "Generated for audit" in report
    assert "Total snapshots: <strong>2</strong>" in report
    assert "<strong>environment</strong>: test" in report
    assert "<strong>owner</strong>: webui" in report
    assert "snapshot-1" in report
    assert "snapshot-2" in report
    assert "First row" in report
    assert "Second row" in report


def test_build_snapshot_html_report_handles_empty_rows_and_metadata():
    report = build_snapshot_html_report([], title="Empty Report")

    assert "Total snapshots: <strong>0</strong>" in report
    assert "No metadata provided." in report
    assert "No snapshot rows available." in report
