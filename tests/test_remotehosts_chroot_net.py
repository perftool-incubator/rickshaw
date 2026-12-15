"""create_chroot must not give the never-started mount-source container a network."""

import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from test_remotehosts_tool_tags import import_remotehosts


@pytest.fixture
def remotehosts(tmp_path):
    module = import_remotehosts()
    module.thread_logger = MagicMock()
    module.endpoints.dump_json = json.dumps
    module.endpoints.get_result_log_level = lambda result: "info"
    module.settings = {
        "dirs": {
            "local": {"endpoint": str(tmp_path), "base": "/run", "conf": str(tmp_path)},
            "remote": {"cfg": "/remote/cfg", "data": "/remote/data"},
        },
        "misc": {"ssh-private-key": "test-only", "run-id": "run"},
    }
    module.args = SimpleNamespace(
        endpoint_index=0,
        endpoint_label="remotehosts-0",
        validate=False,
    )
    return module


def test_create_chroot_create_uses_no_network(remotehosts):
    commands = []

    def run_remote(connection, command):
        commands.append(command)
        stdout = "/container-root\n" if command.startswith("podman mount") else "container-id\n"
        return SimpleNamespace(exited=0, stdout=stdout, stderr="")

    remotehosts.endpoints.run_remote = run_remote
    remotehosts.create_chroot("thread", "remote", "client-1", "container",
                              MagicMock(), "test-image", [])
    create = next(command for command in commands if command.startswith("podman create"))
    assert "--net=none" in create.split()
