import pytest

from open_webui.experimental.snapshot_policy import (
    ANALYST_MODE,
    OWNER_MODE,
    VIEWER_MODE,
    can_analyze_workspace,
    can_manage_workspace,
    can_view_workspace,
    is_analyst_mode,
    is_owner_mode,
    is_viewer_mode,
    require_owner_override,
)


def test_mode_helpers_match_expected_roles():
    assert is_viewer_mode(VIEWER_MODE) is True
    assert is_analyst_mode(ANALYST_MODE) is True
    assert is_owner_mode(OWNER_MODE) is True

    assert is_viewer_mode(ANALYST_MODE) is False
    assert is_analyst_mode(OWNER_MODE) is False
    assert is_owner_mode(VIEWER_MODE) is False


def test_view_access_for_all_known_modes():
    assert can_view_workspace(VIEWER_MODE) is True
    assert can_view_workspace(ANALYST_MODE) is True
    assert can_view_workspace(OWNER_MODE) is True
    assert can_view_workspace("unknown") is False


def test_analyze_access_restricted_to_analyst_and_owner():
    assert can_analyze_workspace(VIEWER_MODE) is False
    assert can_analyze_workspace(ANALYST_MODE) is True
    assert can_analyze_workspace(OWNER_MODE) is True


def test_manage_access_restricted_to_owner():
    assert can_manage_workspace(VIEWER_MODE) is False
    assert can_manage_workspace(ANALYST_MODE) is False
    assert can_manage_workspace(OWNER_MODE) is True


def test_owner_override_allows_owner():
    require_owner_override(OWNER_MODE, "delete_snapshot")


def test_owner_override_denies_non_owner():
    with pytest.raises(PermissionError, match="Owner mode required"):
        require_owner_override(VIEWER_MODE, "delete_snapshot")

    with pytest.raises(PermissionError, match="Owner mode required"):
        require_owner_override(ANALYST_MODE, "delete_snapshot")
