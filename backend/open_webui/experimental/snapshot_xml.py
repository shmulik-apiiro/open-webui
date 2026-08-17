from __future__ import annotations

from collections.abc import Mapping
import xml.etree.ElementTree as ET
from typing import Any


def parse_snapshot_manifest_xml(
    manifest_xml: str,
    *,
    field_defaults: Mapping[str, Any] | None = None,
    merge_mode: bool = False,
) -> list[dict[str, Any]]:
    root = ET.fromstring(manifest_xml)
    defaults = dict(field_defaults or {})

    rows: list[dict[str, Any]] = []
    for entry in root.findall(".//entry"):
        row = _map_entry_to_row_dict(entry, defaults=defaults, merge_mode=merge_mode)
        rows.append(row)

    return rows


def _map_entry_to_row_dict(
    entry: ET.Element, *, defaults: Mapping[str, Any], merge_mode: bool
) -> dict[str, Any]:
    row = dict(defaults)

    id_value = _read_field(entry, "id")
    workspace_id = _read_field(entry, "workspace_id", "workspaceId")
    title = _read_field(entry, "title")
    created_at = _read_field(entry, "created_at", "createdAt")
    updated_at = _read_field(entry, "updated_at", "updatedAt")
    content = _read_content(entry)

    if id_value is not None:
        row["id"] = id_value
    if workspace_id is not None:
        row["workspace_id"] = workspace_id
    if title is not None:
        row["title"] = title
    if created_at is not None:
        row["created_at"] = created_at
    if updated_at is not None:
        row["updated_at"] = updated_at
    if content is not None:
        row["content"] = content

    if merge_mode:
        row = {key: value for key, value in row.items() if value is not None}

    return row


def _read_field(entry: ET.Element, *names: str) -> str | None:
    for name in names:
        if name in entry.attrib:
            return entry.attrib[name]

        node = entry.find(name)
        if node is None:
            continue
        if node.text is not None:
            return node.text
    return None


def _read_content(entry: ET.Element) -> dict[str, Any] | None:
    content_node = entry.find("content")
    if content_node is None:
        return None

    content: dict[str, Any] = {}
    for field in list(content_node):
        content[field.tag] = field.text
    return content
