import ipaddress
import json
import logging
import socket
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import requests

log = logging.getLogger(__name__)

_MAX_PAYLOAD_BYTES = 100_000
_CONNECT_TIMEOUT_SECONDS = 3.0
_READ_TIMEOUT_SECONDS = 5.0
_BLOCKED_HOSTS = {"metadata.google.internal"}
_BLOCKED_IPS = {
    ipaddress.ip_address("169.254.169.254"),
    ipaddress.ip_address("fd00:ec2::254"),
}
_PII_KEYS = {"email", "phone", "ssn", "address", "name", "full_name"}


def _sanitize_for_log(value: str) -> str:
    return "".join(ch for ch in value if ch >= " " and ch not in "\x7f")


def _is_blocked_ip(address: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if address in _BLOCKED_IPS:
        return True
    return any(
        [
            address.is_private,
            address.is_loopback,
            address.is_link_local,
            address.is_multicast,
            address.is_reserved,
            address.is_unspecified,
        ]
    )


def _resolve_and_validate_host(hostname: str) -> str:
    if not hostname:
        raise ValueError("snapshot URL host is required")
    lowered = hostname.lower()
    if lowered in _BLOCKED_HOSTS:
        raise ValueError("snapshot URL host is not allowed")

    try:
        infos = socket.getaddrinfo(hostname, None, type=socket.SOCK_STREAM)
    except socket.gaierror as exc:
        raise ValueError("snapshot URL host could not be resolved") from exc

    validated: list[str] = []
    for info in infos:
        ip_text = info[4][0]
        ip_value = ipaddress.ip_address(ip_text)
        if _is_blocked_ip(ip_value):
            raise ValueError("snapshot URL resolves to a blocked address")
        validated.append(ip_text)

    if not validated:
        raise ValueError("snapshot URL host has no routable addresses")
    return validated[0]


@dataclass(slots=True)
class _PinnedIPHTTPSAdapter(requests.adapters.HTTPAdapter):
    pinned_ip: str
    expected_host: str

    def get_connection_with_tls_context(self, request, verify, proxies=None, cert=None):
        prepared = request.copy()
        split = urlsplit(prepared.url)
        if split.hostname is None or split.hostname.lower() != self.expected_host.lower():
            raise ValueError("snapshot URL host changed unexpectedly")
        port = split.port or 443
        path = split.path or "/"
        if split.query:
            path = f"{path}?{split.query}"
        prepared.url = f"https://{self.pinned_ip}:{port}{path}"
        prepared.headers["Host"] = split.netloc
        return super().get_connection_with_tls_context(prepared, verify=verify, proxies=proxies, cert=cert)


def _validate_preview_payload(payload: Any) -> dict[str, Any]:
    if not isinstance(payload, dict):
        raise ValueError("snapshot preview payload must be an object")

    if "id" not in payload or not isinstance(payload["id"], str) or not payload["id"].strip():
        raise ValueError("snapshot preview id must be a non-empty string")
    if "name" not in payload or not isinstance(payload["name"], str) or not payload["name"].strip():
        raise ValueError("snapshot preview name must be a non-empty string")

    tags = payload.get("tags", [])
    if not isinstance(tags, list) or any(not isinstance(tag, str) for tag in tags):
        raise ValueError("snapshot preview tags must be a list of strings")

    preview_data = payload.get("data", {})
    if not isinstance(preview_data, dict):
        raise ValueError("snapshot preview data must be an object")

    created_at = payload.get("created_at")
    updated_at = payload.get("updated_at")
    if created_at is not None and not isinstance(created_at, str):
        raise ValueError("snapshot preview created_at must be a string")
    if updated_at is not None and not isinstance(updated_at, str):
        raise ValueError("snapshot preview updated_at must be a string")

    return payload


def _redact_pii(data: dict[str, Any]) -> dict[str, Any]:
    redacted: dict[str, Any] = {}
    for key, value in data.items():
        if key.lower() in _PII_KEYS:
            redacted[key] = "***"
        else:
            redacted[key] = value
    return redacted


def fetch_snapshot_preview_row(url: str, user_id: str) -> dict[str, Any]:
    split = urlsplit(url)
    if split.scheme.lower() != "https":
        raise ValueError("snapshot URL must use HTTPS")
    if split.username or split.password:
        raise ValueError("snapshot URL must not include credentials")

    pinned_ip = _resolve_and_validate_host(split.hostname or "")
    timeout = (_CONNECT_TIMEOUT_SECONDS, _READ_TIMEOUT_SECONDS)

    session = requests.Session()
    session.mount("https://", _PinnedIPHTTPSAdapter(pinned_ip=pinned_ip, expected_host=split.hostname or ""))
    try:
        response = session.get(url, allow_redirects=False, timeout=timeout)
        response.raise_for_status()
    except requests.Timeout as exc:
        raise TimeoutError("snapshot preview request timed out") from exc
    except requests.RequestException as exc:
        safe_host = _sanitize_for_log(split.hostname or "")
        log.warning("Snapshot preview fetch failed", extra={"host": safe_host, "error": str(exc.__class__.__name__)})
        raise
    finally:
        session.close()

    body = response.content
    if len(body) > _MAX_PAYLOAD_BYTES:
        raise ValueError("snapshot preview payload is too large")
    payload = _validate_preview_payload(response.json())

    mapped = {
        "id": payload["id"].strip(),
        "user_id": user_id,
        "name": payload["name"].strip(),
        "data": _redact_pii(payload.get("data", {})),
        "tags": payload.get("tags", []),
        "created_at": payload.get("created_at") or payload.get("updated_at") or "",
        "updated_at": payload.get("updated_at") or payload.get("created_at") or "",
    }
    json.dumps(mapped, ensure_ascii=False, separators=(",", ":"))
    return mapped
