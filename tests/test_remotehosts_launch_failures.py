"""Engine-launch failures must propagate and never start absent engines."""

import contextlib
import json
import logging
import queue
import threading
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from test_remotehosts_tool_tags import import_remotehosts


@pytest.fixture
def remotehosts():
    module = import_remotehosts()
    module.thread_logger = MagicMock()
    module.logger = logging.getLogger("remotehosts-launch-test")
    module.args = SimpleNamespace(endpoint_index=0)
    endpoint_settings = {
        "remote-user": "root", "userenv": "test", "osruntime": "podman",
        "host-mounts": [], "podman-settings": {}, "cpu-partitioning": False,
        "numa-node": None, "controller-ip-address": "192.0.2.1",
    }
    remote = {"config": {"host": "sut", "settings": endpoint_settings},
              "engines": [{"role": "client", "ids": [1, 2]}]}
    module.settings = {
        "run-file": {"endpoints": [{"remotes": [remote]}]},
        "engines": {"remotes": {"sut": {"arch": "x86_64"}}},
        "misc": {"run-id": "run"},
    }
    module.endpoints.remote_connection = lambda *args, **kwargs: contextlib.nullcontext(object())
    module.endpoints.get_engine_id_image = MagicMock(return_value={"image": "image"})
    module.endpoints.get_result_log_level = lambda result: "info"
    module.endpoints.run_remote = MagicMock(return_value=SimpleNamespace(exited=0, stdout="", stderr=""))
    module.create_podman = MagicMock(return_value=0)
    module.start_podman = MagicMock(return_value=0)
    return module


def run_worker(module):
    work = queue.Queue()
    work.put(0)
    statuses = [None]
    module.launch_engines_worker_thread(0, work, statuses)
    assert work.unfinished_tasks == 0
    return statuses[0]


def test_create_failure_skips_only_failed_engine_and_reports_failure(remotehosts):
    remotehosts.create_podman.side_effect = [125, 0]
    assert run_worker(remotehosts) != 0
    assert [call.args[2] for call in remotehosts.start_podman.call_args_list] == ["client-2"]


def test_start_failure_is_reported(remotehosts):
    remotehosts.start_podman.side_effect = [125, 0]
    assert run_worker(remotehosts) != 0


def test_missing_image_does_not_start_that_engine(remotehosts):
    remotehosts.endpoints.get_engine_id_image.side_effect = [None, {"image": "image"}]
    assert run_worker(remotehosts) != 0
    assert [call.args[2] for call in remotehosts.start_podman.call_args_list] == ["client-2"]


def test_unavailable_container_inventory_does_not_create_or_start(remotehosts):
    remotehosts.endpoints.run_remote.return_value = SimpleNamespace(exited=125, stdout="", stderr="failed")
    assert run_worker(remotehosts) != 0
    remotehosts.create_podman.assert_not_called()
    remotehosts.start_podman.assert_not_called()


def test_existing_container_removal_failure_stops_creation(remotehosts):
    def run_remote(connection, command):
        if command.startswith("podman ps"):
            name = command.split("'name=", 1)[1].split("'", 1)[0]
            return SimpleNamespace(exited=0, stdout=name + "\n", stderr="")
        return SimpleNamespace(exited=125, stdout="", stderr="failed")

    remotehosts.endpoints.run_remote = run_remote
    assert run_worker(remotehosts) != 0
    remotehosts.create_podman.assert_not_called()
    remotehosts.start_podman.assert_not_called()


def test_failed_chroot_creation_does_not_start_chroot(remotehosts):
    remote = remotehosts.settings["run-file"]["endpoints"][0]["remotes"][0]
    remote["config"]["settings"]["osruntime"] = "chroot"
    remotehosts.create_chroot = MagicMock(return_value={"success": False, "mount": None})
    remotehosts.start_chroot = MagicMock()
    assert run_worker(remotehosts) != 0
    remotehosts.start_chroot.assert_not_called()
    assert remote["chroots"]["client-1"]["success"] is False


def test_ssh_exception_is_reported_and_queue_is_released(remotehosts):
    def fail_connection(*args, **kwargs):
        raise OSError("sensitive connection detail")

    remotehosts.endpoints.remote_connection = fail_connection
    assert run_worker(remotehosts) != 0
    assert "sensitive connection detail" not in str(remotehosts.thread_logger.call_args_list)


def test_successful_launch_reports_success(remotehosts):
    assert run_worker(remotehosts) == 0
    assert remotehosts.start_podman.call_count == 2


def test_launch_engines_propagates_worker_pool_result(remotehosts):
    remotehosts.create_thread_pool = MagicMock(return_value=1)
    assert remotehosts.launch_engines() == 1


def test_concurrent_remote_failure_propagates_to_aggregate(remotehosts):
    first = remotehosts.settings["run-file"]["endpoints"][0]["remotes"][0]
    first["engines"] = [{"role": "client", "ids": [1]}]
    second = {"config": {"host": "sut2", "settings": dict(first["config"]["settings"])},
              "engines": [{"role": "server", "ids": [1]}]}
    remotehosts.settings["run-file"]["endpoints"][0]["remotes"].append(second)
    remotehosts.settings["engines"]["remotes"]["sut2"] = {"arch": "x86_64"}
    remotehosts.endpoints.dump_json = json.dumps
    remotehosts.create_podman.side_effect = lambda *args: 125 if args[2] == "client-1" else 0
    assert remotehosts.launch_engines() != 0
    assert [call.args[2] for call in remotehosts.start_podman.call_args_list] == ["server-1"]


def test_start_podman_returns_remote_failure(remotehosts):
    module = import_remotehosts()
    module.thread_logger = MagicMock()
    module.endpoints.dump_json = json.dumps
    module.endpoints.get_result_log_level = lambda result: "error"
    module.endpoints.run_remote = MagicMock(return_value=SimpleNamespace(exited=125, stdout="", stderr="failed"))
    assert module.start_podman("thread", "remote", "engine", "container", object()) == 125


def test_chroot_mount_failure_retains_partial_cleanup_state():
    module = import_remotehosts()
    module.thread_logger = MagicMock()
    module.endpoints.dump_json = json.dumps
    module.endpoints.get_result_log_level = lambda result: "info"
    module.settings = {"dirs": {"remote": {"data": "/data"}}}

    def run_remote(connection, command):
        if command.startswith("podman create"):
            return SimpleNamespace(exited=0, stdout="container-id\n", stderr="")
        if command.startswith("podman mount"):
            return SimpleNamespace(exited=0, stdout="/mounted\n", stderr="")
        if "--make-rslave" in command:
            return SimpleNamespace(exited=1, stdout="", stderr="failed")
        return SimpleNamespace(exited=0, stdout="", stderr="")

    module.endpoints.run_remote = run_remote
    connection = MagicMock()
    info = module.create_chroot("thread", "remote", "engine", "container", connection, "image", [])
    assert info["success"] is False
    assert info["id"] == "container-id"
    assert info["mount"] == "/mounted"
    assert info["mounts"]["regular"] == ["/mounted/shared-engines-dir"]
    assert info["mounts"]["rbind"] == ["/mounted/proc"]
    connection.put.assert_not_called()


def test_chroot_start_returns_remote_failure(remotehosts):
    module = import_remotehosts()
    module.thread_logger = MagicMock()
    module.endpoints.dump_json = json.dumps
    module.endpoints.get_result_log_level = lambda result: "error"
    module.endpoints.run_remote = MagicMock(return_value=SimpleNamespace(exited=125, stdout="", stderr="failed"))
    module.settings = {"dirs": {"local": {"base": "/run", "endpoint": "/ep"},
                                "remote": {"logs": "/logs"}}}
    module.args = SimpleNamespace(engine_script_start_timeout=1, max_sample_failures=1,
                                  roadblock_id="run", roadblock_passwd="test-only")
    assert module.start_chroot("thread", "remote", "engine", "container", object(),
                               "host", "192.0.2.1", 0, None, "/mounted") == 125


def test_main_aborts_deployment_without_registering_missing_followers(remotehosts):
    module = remotehosts
    module.args = SimpleNamespace(
        validate=False, log_level="normal", run_file="run.json", rickshaw_dir="/repo",
        endpoint_index=0, crucible_dir="/crucible", engine_topology_file="topology.json",
        roadblock_id="run", endpoint_label="remotehosts-1", roadblock_passwd="test-only",
        endpoint_deploy_timeout=10, max_sample_failures=1,
    )
    ticket_settings = {
        "run-file": {"endpoints": [{}]},
        "dirs": {"local": {"roadblock-msgs": "/logs", "engine-cmds": "/commands", "endpoint": "/endpoint"}},
        "rickshaw": {"roadblock": {"timeouts": {}}},
        "engines": {"new-followers": ["client-1", "server-1"]},
    }
    module.endpoints.setup_logger = MagicMock(return_value=MagicMock())
    module.endpoints.log_env = MagicMock()
    module.endpoints.log_cli = MagicMock()
    module.endpoints.init_settings = MagicMock(return_value=ticket_settings)
    module.endpoints.load_settings = MagicMock(return_value=ticket_settings)
    module.endpoints.create_local_dirs = MagicMock()
    module.endpoints.process_pre_deploy_roadblock = MagicMock(return_value=0)
    # A buggy successful roadblock response must not erase launch failure.
    module.endpoints.process_roadblocks = MagicMock(return_value=0)
    module.endpoints.log_settings = MagicMock()
    module.activate_profile_connection_lock = MagicMock()
    module.check_base_requirements = MagicMock(return_value=0)
    module.build_unique_remote_configs = MagicMock(return_value=0)
    module.create_remote_dirs = MagicMock()
    module.copy_rickshaw_settings_to_remotes = MagicMock(return_value=0)
    module.remotes_pull_images = MagicMock(return_value=0)
    module.set_total_cpu_partitions = MagicMock()
    module.launch_engines = MagicMock(return_value=1)
    old_hook = threading.excepthook
    try:
        assert module.main() == 1
    finally:
        threading.excepthook = old_hook
    kwargs = module.endpoints.process_roadblocks.call_args.kwargs
    assert kwargs["early_abort"] is True
    assert kwargs["new_followers"] == []
