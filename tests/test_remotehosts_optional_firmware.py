"""Remote engines tolerate an absent implicit firmware directory."""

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
        engine_script_start_timeout=1,
        max_sample_failures=1,
        roadblock_id="run",
        roadblock_passwd="test-only",
    )
    return module


@pytest.mark.parametrize("probe_exit,expected", [(0, True), (1, False), (255, True)])
def test_podman_uses_optional_firmware_only_when_available(
    remotehosts, probe_exit, expected
):
    commands = []

    def run_remote(connection, command):
        commands.append(command)
        return SimpleNamespace(
            exited=probe_exit if command == "test -d /lib/firmware" else 0,
            stdout="", stderr=""
        )

    remotehosts.endpoints.run_remote = run_remote
    remotehosts.create_podman(
        "thread", "remote", "client-1", "container", MagicMock(), "host",
        "192.0.2.1", "client", "test-image", 0, None, [], {}
    )
    create = next(command for command in commands if command.startswith("podman create"))
    assert ("source=/lib/firmware,destination=/lib/firmware" in create) is expected
    assert "source=/lib/modules,destination=/lib/modules" in create


def test_explicit_firmware_host_mount_is_not_silently_removed(remotehosts):
    commands = []

    def run_remote(connection, command):
        commands.append(command)
        return SimpleNamespace(exited=1 if command == "test -d /lib/firmware" else 0,
                               stdout="", stderr="")

    remotehosts.endpoints.run_remote = run_remote
    remotehosts.create_podman(
        "thread", "remote", "client-1", "container", MagicMock(), "host",
        "192.0.2.1", "client", "test-image", 0, None,
        [{"src": "/lib/firmware"}], {}
    )
    create = next(command for command in commands if command.startswith("podman create"))
    assert "source=/lib/firmware,destination=/lib/firmware" in create


def test_unavailable_firmware_probe_keeps_mount_and_logs_no_exception(remotehosts):
    commands = []

    def run_remote(connection, command):
        commands.append(command)
        if command == "test -d /lib/firmware":
            raise OSError("sensitive connection detail")
        return SimpleNamespace(exited=0, stdout="", stderr="")

    remotehosts.endpoints.run_remote = run_remote
    remotehosts.create_podman(
        "thread", "remote", "client-1", "container", MagicMock(), "host",
        "192.0.2.1", "client", "test-image", 0, None, [], {}
    )
    create = next(command for command in commands if command.startswith("podman create"))
    assert "source=/lib/firmware,destination=/lib/firmware" in create
    assert "sensitive connection detail" not in str(remotehosts.thread_logger.call_args_list)


@pytest.mark.parametrize("probe_exit,expected", [(0, True), (1, False), (255, True)])
def test_chroot_uses_optional_firmware_only_when_available(
    remotehosts, probe_exit, expected
):
    commands = []

    def run_remote(connection, command):
        commands.append(command)
        stdout = "/container-root\n" if command.startswith("podman mount") else "container-id\n"
        return SimpleNamespace(
            exited=probe_exit if command == "test -d /lib/firmware" else 0,
            stdout=stdout, stderr=""
        )

    remotehosts.endpoints.run_remote = run_remote
    remotehosts.create_chroot("thread", "remote", "client-1", "container",
                              MagicMock(), "test-image", [])
    firmware = [c for c in commands if c.startswith("mount ") and "/lib/firmware " in c]
    assert bool(firmware) is expected
    assert any(c.startswith("mount ") and "/lib/modules " in c for c in commands)
