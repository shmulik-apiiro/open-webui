from open_webui.experimental.snapshot_xml import parse_snapshot_manifest_xml


def test_parse_snapshot_manifest_xml_maps_rows():
    manifest_xml = """
    <manifest>
      <entry>
        <id>snapshot-1</id>
        <workspace_id>workspace-1</workspace_id>
        <title>First snapshot</title>
        <created_at>2026-08-17T10:00:00Z</created_at>
        <updated_at>2026-08-17T10:01:00Z</updated_at>
        <content>
          <message>hello</message>
          <tag>alpha</tag>
        </content>
      </entry>
      <entry id="snapshot-2" workspaceId="workspace-2" title="Second snapshot">
        <createdAt>2026-08-17T11:00:00Z</createdAt>
        <updatedAt>2026-08-17T11:01:00Z</updatedAt>
        <content>
          <message>world</message>
        </content>
      </entry>
    </manifest>
    """

    rows = parse_snapshot_manifest_xml(manifest_xml)

    assert rows == [
        {
            "id": "snapshot-1",
            "workspace_id": "workspace-1",
            "title": "First snapshot",
            "created_at": "2026-08-17T10:00:00Z",
            "updated_at": "2026-08-17T10:01:00Z",
            "content": {"message": "hello", "tag": "alpha"},
        },
        {
            "id": "snapshot-2",
            "workspace_id": "workspace-2",
            "title": "Second snapshot",
            "created_at": "2026-08-17T11:00:00Z",
            "updated_at": "2026-08-17T11:01:00Z",
            "content": {"message": "world"},
        },
    ]


def test_parse_snapshot_manifest_xml_applies_defaults():
    manifest_xml = """
    <manifest>
      <entry>
        <id>snapshot-1</id>
      </entry>
    </manifest>
    """

    rows = parse_snapshot_manifest_xml(
        manifest_xml,
        field_defaults={
            "workspace_id": "workspace-default",
            "title": "Untitled",
            "content": {"source": "xml"},
            "created_at": "2026-08-17T00:00:00Z",
            "updated_at": "2026-08-17T00:00:00Z",
        },
    )

    assert rows == [
        {
            "id": "snapshot-1",
            "workspace_id": "workspace-default",
            "title": "Untitled",
            "content": {"source": "xml"},
            "created_at": "2026-08-17T00:00:00Z",
            "updated_at": "2026-08-17T00:00:00Z",
        }
    ]


def test_parse_snapshot_manifest_xml_merge_mode_omits_none_values():
    manifest_xml = """
    <manifest>
      <entry>
        <id>snapshot-1</id>
      </entry>
    </manifest>
    """

    rows = parse_snapshot_manifest_xml(
        manifest_xml,
        field_defaults={
            "workspace_id": "workspace-default",
            "title": None,
            "content": None,
            "created_at": None,
            "updated_at": None,
        },
        merge_mode=True,
    )

    assert rows == [{"id": "snapshot-1", "workspace_id": "workspace-default"}]
