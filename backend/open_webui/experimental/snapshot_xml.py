import logging
from datetime import datetime, timezone
from typing import Any
from xml.etree import ElementTree

log = logging.getLogger(__name__)

_ALLOWED_ROOT = "snapshot_manifest"
_ALLOWED_ENTRY = "entry"
_ALLOWED_CHILDREN = {"id", "user_id", "name", "created_at", "updated_at", "tags", "data"}
_ALLOWED_DATA_TYPES = {"str", "int", "float", "bool", "null"}


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _sanitize_for_log(value: str) -> str:
    return "".join(ch for ch in value if ch >= " " and ch not in "\x7f")


def _reject_unsafe_xml(raw_xml: str) -> None:
    upper = raw_xml.upper()
    if "<!DOCTYPE" in upper or "<!ENTITY" in upper:
        raise ValueError("XML manifest must not include DTD or ENTITY declarations")


def _parse_bool(value: str) -> bool:
    lowered = value.strip().lower()
    if lowered in {"true", "1"}:
        return True
    if lowered in {"false", "0"}:
        return False
    raise ValueError("Invalid boolean value in XML data field")


def _coerce_data_value(value: str, value_type: str) -> Any:
    if value_type == "str":
        return value
    if value_type == "int":
        return int(value)
    if value_type == "float":
        return float(value)
    if value_type == "bool":
        return _parse_bool(value)
    if value_type == "null":
        return None
    raise ValueError("Unsupported XML data value type")


def _parse_entry_data(data_elem: ElementTree.Element) -> dict[str, Any]:
    data: dict[str, Any] = {}
    for child in data_elem:
        if child.tag != "field":
            raise ValueError("Only <field> nodes are allowed in <data>")
        key = child.attrib.get("key", "").strip()
        if not key:
            raise ValueError("Data field key is required")
        value_type = child.attrib.get("type", "str").strip()
        if value_type not in _ALLOWED_DATA_TYPES:
            raise ValueError("Invalid data field type")
        value_text = child.text or ""
        data[key] = _coerce_data_value(value_text, value_type)
    return data


def _parse_entry_tags(tags_elem: ElementTree.Element) -> list[str]:
    tags: list[str] = []
    for child in tags_elem:
        if child.tag != "tag":
            raise ValueError("Only <tag> nodes are allowed in <tags>")
        tag_text = (child.text or "").strip()
        if tag_text:
            tags.append(tag_text)
    return tags


def parse_snapshot_manifest_xml(xml_manifest: str) -> list[dict[str, Any]]:
    if not isinstance(xml_manifest, str) or not xml_manifest.strip():
        raise ValueError("XML manifest must be a non-empty string")

    _reject_unsafe_xml(xml_manifest)
    try:
        root = ElementTree.fromstring(xml_manifest)
    except ElementTree.ParseError as exc:
        raise ValueError("Invalid XML manifest") from exc

    if root.tag != _ALLOWED_ROOT:
        raise ValueError("XML root element must be <snapshot_manifest>")

    entries: list[dict[str, Any]] = []
    for node in root:
        if node.tag != _ALLOWED_ENTRY:
            raise ValueError("Only <entry> elements are allowed under root")

        entry: dict[str, Any] = {}
        for child in node:
            if child.tag not in _ALLOWED_CHILDREN:
                raise ValueError("Unexpected element in entry")
            if child.tag == "tags":
                entry["tags"] = _parse_entry_tags(child)
            elif child.tag == "data":
                entry["data"] = _parse_entry_data(child)
            else:
                entry[child.tag] = (child.text or "").strip()

        entries.append(entry)

    return entries


def map_manifest_entries_to_snapshot_rows(
    entries: list[dict[str, Any]],
    *,
    merge_mode: bool = False,
    defaults: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    if not isinstance(entries, list):
        raise ValueError("entries must be a list")

    defaults = defaults or {}
    now = _utc_now_iso()
    mapped_rows: list[dict[str, Any]] = []

    for entry in entries:
        if not isinstance(entry, dict):
            raise ValueError("Each entry must be an object")

        row_id = str(entry.get("id") or defaults.get("id") or "").strip()
        if not row_id:
            raise ValueError("Entry id is required")

        user_id = str(entry.get("user_id") or defaults.get("user_id") or "").strip()
        if not user_id:
            raise ValueError("Entry user_id is required")

        name = str(entry.get("name") or defaults.get("name") or "").strip()
        if not name:
            raise ValueError("Entry name is required")

        data = entry.get("data", defaults.get("data", {}))
        if not isinstance(data, dict):
            raise ValueError("Entry data must be an object")

        tags = entry.get("tags", defaults.get("tags", []))
        if not isinstance(tags, list) or any(not isinstance(tag, str) for tag in tags):
            raise ValueError("Entry tags must be a list of strings")

        created_at = str(entry.get("created_at") or defaults.get("created_at") or now).strip()
        updated_at = str(entry.get("updated_at") or defaults.get("updated_at") or created_at).strip()

        row = {
            "id": row_id,
            "user_id": user_id,
            "name": name,
            "data": data,
            "tags": tags,
            "created_at": created_at,
            "updated_at": updated_at,
        }
        if merge_mode:
            row["merge_mode"] = True
        mapped_rows.append(row)

    log.info("Parsed snapshot XML manifest", extra={"entries": len(mapped_rows), "mode": "merge" if merge_mode else "import"})
    return mapped_rows
