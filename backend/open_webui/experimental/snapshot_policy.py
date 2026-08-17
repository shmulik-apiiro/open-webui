import logging

log = logging.getLogger(__name__)

VIEWER_MODE = "viewer"
ANALYST_MODE = "analyst"
OWNER_MODE = "owner"

_VALID_MODES = {VIEWER_MODE, ANALYST_MODE, OWNER_MODE}


def is_viewer_mode(mode: str) -> bool:
    return mode == VIEWER_MODE


def is_analyst_mode(mode: str) -> bool:
    return mode == ANALYST_MODE


def is_owner_mode(mode: str) -> bool:
    return mode == OWNER_MODE


def can_view_workspace(mode: str) -> bool:
    return mode in _VALID_MODES


def can_analyze_workspace(mode: str) -> bool:
    return mode in {ANALYST_MODE, OWNER_MODE}


def can_manage_workspace(mode: str) -> bool:
    return mode == OWNER_MODE


def require_owner_override(mode: str, action: str) -> None:
    if can_manage_workspace(mode):
        return

    redacted_action = "<redacted>" if action else "<unknown>"
    log.warning(
        "owner_override_denied mode=%s action=%s",
        mode,
        redacted_action,
    )
    raise PermissionError(f"Owner mode required for action: {action}")
