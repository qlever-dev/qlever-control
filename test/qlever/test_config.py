import argparse
from unittest.mock import MagicMock, patch

import pytest

from qlever.config import post_parse_warnings


# The SELinux warning needs a container, the setting at `no` and an enforcing
# SELinux. Commands without the setting never warn.
@pytest.mark.parametrize(
    "fields, enforcing, expected_warnings",
    [
        pytest.param(
            {"system": "docker", "disable_selinux": "no"},
            True,
            1,
            id="all-conditions-met",
        ),
        pytest.param(
            {"ui_system": "podman", "disable_selinux": "no"},
            True,
            1,
            id="ui-command",
        ),
        pytest.param(
            {"system": "native", "disable_selinux": "no"},
            True,
            0,
            id="native",
        ),
        pytest.param(
            {"system": "docker", "disable_selinux": "yes"},
            True,
            0,
            id="turned-on",
        ),
        pytest.param(
            {"system": "docker", "disable_selinux": "no"},
            False,
            0,
            id="not-enforcing",
        ),
        pytest.param(
            {"system": "docker"},
            True,
            0,
            id="command-without-setting",
        ),
    ],
)
@patch("qlever.config.log")
@patch("qlever.config.selinux_enforcing")
def test_post_parse_warnings_selinux(
    mock_selinux_enforcing, mock_log, fields, enforcing, expected_warnings
):
    mock_selinux_enforcing.return_value = enforcing
    args = argparse.Namespace(command_object=MagicMock(), **fields)

    post_parse_warnings(args, qleverfile_exists=True)

    assert mock_log.warning.call_count == expected_warnings
