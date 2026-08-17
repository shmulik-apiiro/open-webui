import pytest

from open_webui.experimental.snapshot_xml import (
    map_manifest_entries_to_snapshot_rows,
    parse_snapshot_manifest_xml,
)


def test_parse_snapshot_manifest_xml_and_map_rows():
    xml = """
    <snapshot_manifest>
      <entry>
        <id>snap_1</id>
        <user_id>user_1</user_id>
        <name>First</name>
        <created_at>2026-08-17T10:00:00Z</created_at>
        <updated_at>2026-08-17T10:10:00Z</updated_at>
        <tags><tag>a</tag><tag>b</tag></tags>
        <data>
          <field key="topic" type="str">notes</field>
          <field key="count" type="int">3</field>
          <field key="ok" type="bool">true</field>
        </data>
      </entry>
    </snapshot_manifest>
    """
    entries = parse_snapshot_manifest_xml(xml)
    rows = map_manifest_entries_to_snapshot_rows(entries)
    assert rows == [
        {
            "id": "snap_1",
            "user_id": "user_1",
            "name": "First",
            "data": {"topic": "notes", "count": 3, "ok": True},
            "tags": ["a", "b"],
            "created_at": "2026-08-17T10:00:00Z",
            "updated_at": "2026-08-17T10:10:00Z",
        }
    ]


def test_map_manifest_entries_defaults_and_merge_mode():
    entries = [{"id": "snap_2", "name": "Second"}]
    rows = map_manifest_entries_to_snapshot_rows(
        entries,
        merge_mode=True,
        defaults={
            "user_id": "user_default",
            "data": {"origin": "xml"},
            "tags": ["imported"],
            "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-01T00:00:00Z",
        },
    )
    assert rows == [
        {
            "id": "snap_2",
            "user_id": "user_default",
            "name": "Second",
            "data": {"origin": "xml"},
            "tags": ["imported"],
            "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-01T00:00:00Z",
            "merge_mode": True,
        }
    ]


def test_parse_rejects_unsafe_or_invalid_xml():
    with pytest.raises(ValueError):
        parse_snapshot_manifest_xml(
            """<?xml version="1.0"?><!DOCTYPE x [ <!ENTITY xxe SYSTEM "file:///etc/passwd"> ]><snapshot_manifest/>"""
        )
    with pytest.raises(ValueError):
        parse_snapshot_manifest_xml("<root />")


def test_map_manifest_entries_requires_required_fields():
    with pytest.raises(ValueError):
        map_manifest_entries_to_snapshot_rows([{"user_id": "u", "name": "n"}])
    with pytest.raises(ValueError):
        map_manifest_entries_to_snapshot_rows([{"id": "i", "name": "n"}])
    with pytest.raises(ValueError):
        map_manifest_entries_to_snapshot_rows([{"id": "i", "user_id": "u"}])
