"""Offline planning, Podman construction and failed deployments without root or SSH."""

from contextlib import contextmanager
from copy import deepcopy
import json
import logging
from pathlib import Path
import shlex
from types import SimpleNamespace
from unittest.mock import Mock

import jsonschema
import pytest

from rickshaw_lib.remote_network import plan_network, METADATA
from rickshaw_lib.run_planner import RunPlanner
from test_remotehosts_tool_tags import import_remotehosts

ROOT = Path(__file__).resolve().parents[1]
OWNER = "0123456789abcdef"


def remote(name, role, ids=1, **settings):
    assignment = {"role": role}
    if role != "profiler":
        assignment["ids"] = ids
    return {"config": {"host": name, "settings": settings}, "engines": [assignment]}


@pytest.fixture
def document():
    return {
        "benchmarks": [{"name": "test", "ids": 1, "mv-params": {"sets": []}}],
        "endpoints": [{
            "type": "remotehosts",
            "settings": {"network": "ovnk-emu", "underlay-interface": "ens1",
                         "controller-ip-address": "192.0.2.1"},
            "remotes": [remote("a", "client"), remote("b", "server", **{"underlay-interface": "ens2"})],
        }],
    }


def test_plan_is_stable_and_groups_by_host(document):
    ep = document["endpoints"][0]
    ep["settings"]["overlay-cidr"] = "172.20.4.0/23"
    ep["remotes"] += [remote("a", "server", ["2-3", 8]), remote("a", "client", "2+3-4"),
                      remote("c", "profiler", osruntime="chroot")]
    original = deepcopy(document)
    result = plan_network(document, OWNER)
    assert document == original
    ep["remotes"].reverse()
    assert plan_network(document, OWNER) == result
    assert list(result) == ["a", "b"]
    assert result["b"]["host"]["subnet"] == "172.20.5.0/24"
    assert result["b"]["host"]["interface"] == "ens2"
    assert result["a"]["host"]["mac"] == "0a:58:ac:14:04:01"
    pods = result["a"]["host"]["pods"]
    assert [pod["ip"] for pod in pods] == [f"172.20.4.{i}" for i in range(2, 9)]
    assert len({p["veth"] for p in pods}) == len(pods)
    assert all(len(p["veth"]) <= 15 and OWNER in p["netns"] for p in pods)


def test_same_id_different_roles_and_single_host(document):
    ep = document["endpoints"][0]
    ep["remotes"] = [remote("a", "server"), remote("a", "client")]
    ep["settings"]["overlay-cidr"] = "10.5.1.0/24"
    pods = plan_network(document, OWNER)["a"]["host"]["pods"]
    assert [(p["name"], p["ip"], p["ofport"]) for p in pods] == [
        ("client-1", "10.5.1.2", 11), ("server-1", "10.5.1.3", 12)]


@pytest.mark.parametrize("key,value", [
    ("network", "typo"), ("underlay-interface", "a b"), ("geneve-port", 65536),
    ("geneve-checksum", 1), ("enable-conntrack", "false"), ("mtu-offset", 57),
    ("ovs-bridge", "x" * 16), ("pod-mtu", 0), ("overlay-cidr", "not-a-network"),
])
def test_schema_rejects_invalid_fields(document, key, value):
    ep = document["endpoints"][0]
    ep["settings"][key] = value
    schema = json.loads((ROOT / "schema/remotehosts.json").read_text())
    assert not jsonschema.Draft201909Validator(schema).is_valid(ep)


@pytest.mark.parametrize("changes,error", [
    ({"osruntime": "chroot"}, "requires osruntime"),
    ({"user": "other"}, "requires root"),
    ({"controller-ip-address": "127.0.0.1"}, "reachable controller"),
    ({"controller-ip-address": "10.128.1.9"}, "reachable controller"),
    ({"overlay-cidr": "10.5.0.0/24"}, "one /24"),
    ({"overlay-cidr": "10.5.0.1/16"}, "host bits"),
    ({"overlay-cidr": "127.0.0.0/16"}, "unicast"),
    ({"ovs-bridge": "ens1"}, "must differ"),
    ({"podman-settings": {"env-vars": [{"var": "RICKSHAW_POD_IP", "value": "a"}]}}, "reserved"),
])
def test_effective_validation(document, changes, error):
    document["endpoints"][0]["settings"].update(changes)
    with pytest.raises(ValueError, match=error):
        plan_network(document)


def test_inheritance_is_checked_by_planner_before_expansion(document):
    del document["endpoints"][0]["settings"]["underlay-interface"]
    result = RunPlanner(ROOT, None).plan(document)
    assert not result["validation"]["valid"]
    assert "underlay-interface" in result["validation"]["errors"][0]["message"]


def test_repeated_host_and_policy_conflicts(document):
    ep = document["endpoints"][0]
    ep["remotes"].append(remote("a", "server", 3, **{"underlay-interface": "ens3"}))
    with pytest.raises(ValueError, match="repeated host"):
        plan_network(document)
    ep["remotes"][-1]["config"]["settings"] = {"enable-conntrack": False}
    with pytest.raises(ValueError, match="enable-conntrack"):
        plan_network(document)
    ep["remotes"][-1] = remote("a", "server")
    with pytest.raises(ValueError, match="duplicate"):
        plan_network(document)


def test_split_benchmark_instance_and_unrelated_hosts(document):
    ep = document["endpoints"][0]
    ep["remotes"][1] = remote("b", "server", 2, network="hostNetwork")
    document["benchmarks"][0]["ids"] = "1-2"
    with pytest.raises(ValueError, match="cannot span"):
        plan_network(document)
    document["benchmarks"][0]["ids"] = 1
    document["benchmarks"].append({"name": "other", "ids": 2})
    assert list(plan_network(document)) == ["a"]
    document["endpoints"].append({"type": "kube", "engines": {"server": 1}})
    with pytest.raises(ValueError, match="cannot span"):
        plan_network(document)


def test_engine_limit_is_checked_before_expansion(document):
    document["endpoints"][0]["remotes"][0]["engines"][0]["ids"] = "1-9999999999"
    with pytest.raises(ValueError, match="253"):
        plan_network(document)


class Hosts:
    """Exercise the real phase orchestration and JSON boundary with fake SSH."""

    def __init__(self):
        self.events = []
        self.failures = set()
        self.uploads = {}
        self.facts = {name: {"machine_id": "hash-" + name, "underlay_ip": f"192.0.2.{i}",
                             "underlay_mtu": mtu, "dns": ["192.0.2.53"]}
                      for name, i, mtu in [("a", 10, 9000), ("b", 11, 1500)]}

    @contextmanager
    def connect(self, name):
        def put(source, dest):
            if dest.endswith(".json"):
                self.uploads[name, dest] = json.load(source)

        def run(command, **kwargs):
            args = shlex.split(command)
            if args[0] == "python3":
                assert args[3] == "<"
                request = self.uploads[name, args[4]]
                assert request["owner"] == OWNER
                action = args[2]
                if action != "discover":
                    assert "peers" in request and "mtu" in request
                self.events.append((name, action))
                if (name, action) in self.failures:
                    raise OSError("SSH disconnected")
                return SimpleNamespace(exited=0, stdout=json.dumps(
                    self.facts[name] if action == "discover" else {"ok": True}))
            self.events.append((name, command))
            if args[:2] == ["podman", "ps"]:
                assert "label=rickshaw.ovnk-owner=" + OWNER in args
                return SimpleNamespace(stdout="a" * 64 + "\n")
            return SimpleNamespace(stdout="")
        yield SimpleNamespace(put=put, run=run)


@pytest.fixture
def endpoint(document, tmp_path):
    ep = import_remotehosts()
    ep.logger = logging.getLogger("ovnk-test")
    ep.args = SimpleNamespace(endpoint_index=0, roadblock_id="run", roadblock_passwd="dummy",
                              engine_script_start_timeout=60, max_sample_failures=1,
                              endpoint_label="remotehosts-0", endpoint_deploy_timeout=90)
    ep.settings = {"dirs": {"local": {"endpoint": str(tmp_path), "base": "/base",
                                      "roadblock-msgs": "msgs", "engine-cmds": "cmds"},
                            "remote": {"data": "/data", "cfg": "/cfg"}},
                   "misc": {"ssh-private-key": "dummy", "run-id": "run"},
                   "run-file": document, "rickshaw": {"roadblock": {"timeouts": {}}},
                   "engines": {"new-followers": ["profiler-1"], "remotes": {"a": {}, "b": {}}}}
    ep.hosts = Hosts()
    ep.overlay = ep.Overlay(plan_network(document, OWNER), ep.hosts.connect, tmp_path, "/cfg", "/data", 90)
    ep.endpoints.run_remote = Mock(return_value=SimpleNamespace(exited=0, stdout="", stderr=""))
    ep.endpoints.get_result_log_level = lambda result: "info"
    ep.endpoints.dump_json = json.dumps
    return ep


def create_container(ep, role="client"):
    return ep.create_podman("thread", "a-0", role + "-1", "run_" + role, Mock(), "a",
                            "192.0.2.1", role, "image", 0, None, [],
                            {"device": "/dev/example", "env-vars": [
                                {"var": "X", "value": "foo"}, {"var": "Y", "value": "bar"}]})


@pytest.mark.parametrize("network", [None, "host", "hostNetwork"])
def test_host_modes_are_equivalent(endpoint, network):
    ep = endpoint.settings["run-file"]["endpoints"][0]
    ep["settings"] = {"network": network} if network else {}
    assert plan_network(endpoint.settings["run-file"]) == {}
    endpoint.overlay = None
    create_container(endpoint)
    command = endpoint.endpoints.run_remote.call_args.args[1]
    assert "--net=host" in command and "ovnk" not in command and "--dns" not in command


def test_prepare_launch_snapshot_and_cleanup(endpoint, tmp_path):
    model = endpoint.overlay
    model.prepare()
    assert [event for _, event in endpoint.hosts.events] == [
        phase for phase in ("discover", "preflight", "setup", "snapshot", "verify") for _ in range(2)]
    top = (tmp_path / "ovnk-emu/topology.json").read_text()
    assert "machine_id" not in top and "dummy" not in top
    assert json.loads(top)["a"]["peers"][0]["pod_ip"] == "10.128.1.2"
    assert create_container(endpoint) == 0
    command = endpoint.endpoints.run_remote.call_args.args[1]
    assert f"--network=ns:/var/run/netns/rs-{OWNER}-1" in command
    assert "--dns=192.0.2.53" in command and "--net=host" not in command
    assert "--device /dev/example" in command and "--pid=host" in command
    env = dict(line.split("=", 1) for line in (tmp_path / "client-1_env.txt").read_text().splitlines())
    assert METADATA <= env.keys()
    assert env["X"] == "foo" and env["Y"] == "bar"
    assert env["RICKSHAW_POD_IFACE"] == "eth0"
    assert env["RICKSHAW_POD_IP"] == "10.128.0.2" and env["RICKSHAW_POD_MTU"] == "1400"
    create_container(endpoint, "profiler")
    assert "--net=host" in endpoint.endpoints.run_remote.call_args.args[1]
    assert "RICKSHAW_" not in (tmp_path / "profiler-1_env.txt").read_text()
    endpoint.test_stop("1:2:3")
    assert (tmp_path / "ovnk-emu/after-1-2-3.json").exists()
    assert model.cleanup() == 0
    actions = [event for host, event in endpoint.hosts.events if host == "a"]
    assert next(i for i, cmd in enumerate(actions) if cmd.startswith("podman rm")) < actions.index("cleanup")
    assert model.cleanup() == 0
    assert endpoint.hosts.events.count(("a", "cleanup")) == 1


@pytest.mark.parametrize("error", ["machine_id", "underlay_ip", "mtu", "preflight"])
def test_discovery_or_preflight_failure_never_sets_up_hosts(endpoint, error):
    if error == "preflight":
        endpoint.hosts.failures.add(("b", error))
    elif error == "mtu":
        endpoint.overlay.plan["a"]["options"]["pod-mtu"] = 1443
    else:
        endpoint.hosts.facts["b"][error] = endpoint.hosts.facts["a"][error]
    with pytest.raises((ValueError, RuntimeError)):
        endpoint.overlay.prepare()
    assert endpoint.overlay.cleanup() == 0
    assert not any(action in ("setup", "cleanup") for _, action in endpoint.hosts.events)


def test_setup_lost_reply_and_retry_cleanup_only_failed_host(endpoint):
    endpoint.hosts.failures.update({("a", "setup"), ("b", "cleanup")})
    with pytest.raises(RuntimeError):
        endpoint.overlay.prepare()
    assert endpoint.overlay.cleanup() == 1
    endpoint.hosts.failures.clear()
    assert endpoint.overlay.cleanup() == 0
    assert endpoint.hosts.events.count(("a", "cleanup")) == 1
    assert endpoint.hosts.events.count(("b", "cleanup")) == 2
    assert ("a", "verify") not in endpoint.hosts.events


def test_launch_failure_reports_abort_without_waiting_for_followers(endpoint):
    endpoint.create_remote_dirs = Mock()
    endpoint.copy_rickshaw_settings_to_remotes = Mock(return_value=0)
    endpoint.remotes_pull_images = Mock(return_value=0)
    endpoint.set_total_cpu_partitions = Mock()
    endpoint.endpoints.log_settings = Mock()
    endpoint.endpoints.process_roadblocks = Mock(return_value=0)
    endpoint.endpoints.remote_connection = Mock(side_effect=OSError("no connection"))
    for remote_entry in endpoint.settings["run-file"]["endpoints"][0]["remotes"]:
        remote_entry["config"]["settings"]["remote-user"] = "root"
    assert endpoint.deploy_engines() == 1
    args = endpoint.endpoints.process_roadblocks.call_args.kwargs
    assert args["early_abort"] and not args["new_followers"]


def test_reject_mixed_host_and_management_collision(document):
    ep = document["endpoints"][0]
    ep["remotes"].append(remote("a", "client", 99, network="host"))
    with pytest.raises(ValueError, match="conflicting network"):
        plan_network(document)
    ep["remotes"].pop()
    ep["remotes"][0]["config"]["host"] = "10.128.0.2"
    with pytest.raises(ValueError, match="management address"):
        plan_network(document)


@pytest.mark.parametrize("failure", ["create", "start"])
def test_worker_propagates_podman_failure(endpoint, failure):
    ep = endpoint.settings["run-file"]["endpoints"][0]
    endpoint.endpoints.expand_ids = lambda ids: [ids]
    endpoint.normalize_endpoint_settings(ep, {"userenvs": {"default": {"benchmarks": "rhubi9"}}})
    endpoint.endpoints.remote_connection = lambda host, *a, **kw: endpoint.hosts.connect(host)
    endpoint.endpoints.get_engine_id_image = Mock(return_value={"image": "image"})
    endpoint.overlay.prepare()
    commands = []

    def podman(con, cmd):
        commands.append(cmd)
        return SimpleNamespace(exited=int(cmd.startswith("podman " + failure)), stdout="", stderr="")

    endpoint.endpoints.run_remote = podman
    assert endpoint.launch_engines() != 0
    assert any(cmd.startswith("podman create") for cmd in commands)
    assert any(cmd.startswith("podman start") for cmd in commands) == (failure == "start")
    assert endpoint.overlay.cleanup() == 0


def test_exception_after_partial_start_always_cleans_up(endpoint):
    def deploy():
        endpoint.overlay.prepare()
        create_container(endpoint)
        raise RuntimeError("Roadblock interrupted")

    endpoint.deploy_engines = deploy
    with pytest.raises(RuntimeError, match="Roadblock interrupted"):
        endpoint.run_deployment()
    assert endpoint.hosts.events.count(("a", "cleanup")) == 1
    assert endpoint.hosts.events.count(("b", "cleanup")) == 1
    assert any("rickshaw_ssh_id" in event for _, event in endpoint.hosts.events)


def test_cleanup_failure_cannot_look_successful(endpoint, monkeypatch):
    def deploy():
        endpoint.overlay.prepare()
        endpoint.hosts.failures.add(("b", "cleanup"))
        return 0

    endpoint.deploy_engines = deploy
    monkeypatch.setattr(endpoint.time, "sleep", lambda _: None)
    assert endpoint.run_deployment() != 0
    assert endpoint.hosts.events.count(("a", "cleanup")) == 1
    assert endpoint.hosts.events.count(("b", "cleanup")) == 2


def test_direct_server_address_preserved(endpoint, tmp_path):
    endpoint.overlay.prepare()
    endpoint.settings["engines"]["remotes"] = {
        "a": {"engines": ["client-1"]}, "b": {"engines": ["server-1"]}}
    svc = {"ip": "10.128.1.2", "ports": [5201]}
    (tmp_path / "1-1-1:server-start-end.json").write_text(json.dumps({
        "received": [{"payload": {"sender": {"id": "server-1"},
                                  "message": {"command": "user-object", "user-object": {"svc": svc}}}}]
    }))
    endpoint.load_json_file = lambda path: (json.loads(Path(path).read_text()), None)
    endpoint.endpoints.benchmark_topology_for_engine = Mock(return_value=None)
    endpoint.endpoints.get_engine_buddy = Mock(return_value="client-1")
    endpoint.endpoints.create_roadblock_msg = lambda role, name, cmd, obj: {name: obj}
    endpoint.test_start(str(tmp_path), "1-1-1", str(tmp_path))
    relay = json.loads((tmp_path / "server-ip-server-1.json").read_text())
    assert relay == {"client-1": {"svc": svc}}
    assert ("a", "counters") in endpoint.hosts.events


def test_cli_tags_and_endpoint_cleanup_failure(tmp_path, document):
    from test_validate_only import import_rickshaw_run
    runner = import_rickshaw_run()
    state = runner.RunState()
    state.rickshaw_project_dir = str(ROOT)
    state.run_file_schema_file = str(ROOT / "schema/run-file.json")
    state.endpoints = [{"type": "remotehosts", "label": "remotehosts-0", "opts": ""}]
    state.run["run-file"] = str(tmp_path / "run.json")
    state.base_endpoint_run_dir = str(tmp_path)
    path = Path(state.run["run-file"])
    path.write_text(json.dumps(document))
    state.validate_endpoint_schemas()
    tags = {tag["name"]: tag["val"] for tag in state.run["tags"]}
    assert tags["network-model"] == "ovnk-emu" and tags["ovnk-conntrack"] == "true"
    state.endpoint_processes = [(SimpleNamespace(wait=lambda: 1), Mock())]
    runner.run_cmd = Mock(return_value=(None, "", 1))
    assert state.wait_for_endpoints()
    document["endpoints"][0]["settings"]["osruntime"] = "chroot"
    path.write_text(json.dumps(document))
    with pytest.raises(SystemExit):
        state.validate_endpoint_schemas()
