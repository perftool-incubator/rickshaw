"""Unprivileged tests of the remote ovnk-emu helper. No host networking is changed."""

import json
import shutil
import subprocess
from types import SimpleNamespace

import pytest

from endpoints.remotehosts import ovnk_host as ovnk
from rickshaw_lib.remote_network import plan_network


@pytest.fixture
def plan():
    document = {
        "benchmarks": [{"name": "test", "ids": [1, 2]}],
        "endpoints": [{
            "type": "remotehosts",
            "settings": {"network": "ovnk-emu", "underlay-interface": "ens3f0",
                         "controller-ip-address": "192.0.2.1"},
            "remotes": [
                {"config": {"host": host}, "engines": [{"role": role, "ids": "1-2"}]}
                for host, role in (("a", "client"), ("b", "server"))
            ],
        }],
    }
    request = plan_network(document, "0123456789abcdef")["a"]
    request["host"].update(machine_id="abc", dns=["192.0.2.53"], underlay_ip="198.51.100.1", underlay_mtu=1500)
    request["mtu"] = 1400
    request["peers"] = [{"subnet": "10.128.1.0/24", "underlay_ip": "198.51.100.2",
                         "mac": "0a:58:0a:80:01:01", "pod_ip": "10.128.1.2"}]
    return request


@pytest.mark.parametrize("tracking", [True, False])
def test_flow_paths(plan, tracking):
    plan["options"]["enable-conntrack"] = tracking
    flows = "\n".join(ovnk.flows(plan)) + "\n"
    assert ("ct(zone=64000,table=2)" in flows) == tracking
    assert ("ct(commit,zone=64000)" in flows) == tracking
    assert ("ct_state=+trk+inv,actions=drop" in flows) == tracking
    assert "arp,arp_tpa=10.128.0.3,actions=output:12" in flows
    assert "nw_dst=10.128.0.2,actions=mod_dl_dst:0a:58:0a:80:00:02,output:11" in flows
    assert ("in_port=1,tun_id=74565,tun_src=198.51.100.2,tun_dst=198.51.100.1,"
            "nw_src=10.128.1.0/24,nw_dst=10.128.0.0/24") in flows
    assert "dec_ttl,set_field:74565->tun_id,set_field:198.51.100.2->tun_dst,output:1" in flows
    assert "ip,nw_dst=10.128.0.0/14,actions=drop" in flows
    assert "ip,nw_src=10.128.0.0/24,actions=ct_clear,output:LOCAL" in flows
    if shutil.which("ovs-ofctl"):
        # The parser runs offline without connecting to a datapath or daemon.
        subprocess.run(["ovs-ofctl", "-O", "OpenFlow13", "parse-flows", "-"],
                       input=flows, text=True, check=True, capture_output=True)


def test_stub_resolver(monkeypatch, tmp_path):
    stub = tmp_path / "stub"
    upstream = tmp_path / "upstream"
    stub.write_text("nameserver 127.0.0.53\nnameserver ::1\n")
    monkeypatch.setattr(ovnk, "Path", lambda path: stub if path == "/etc/resolv.conf" else upstream)
    with pytest.raises(RuntimeError, match="No IPv4 nameservers"):
        ovnk.nameservers()
    upstream.write_text("nameserver 192.0.2.11\n")
    assert ovnk.nameservers() == ["192.0.2.11"]


def test_discovery(plan, monkeypatch, tmp_path):
    monkeypatch.setattr(ovnk.os, "geteuid", lambda: 0)
    monkeypatch.setattr(ovnk.shutil, "which", lambda _: True)
    monkeypatch.setattr(ovnk, "nameservers", lambda: ["192.0.2.11"])
    monkeypatch.setattr(ovnk, "Path", lambda name: tmp_path / name.split("/")[-1])
    (tmp_path / "machine-id").write_text("example-machine")
    routes = [{"dst": "default"}]

    def read(*args):
        if "link" in args:
            return '[{"mtu":1500,"flags":["UP", "LOWER_UP"]}]'
        if "addr" in args:
            return '[{"addr_info":[{"local":"198.51.100.4", "scope":"global"}]}]'
        if "route" in args:
            return json.dumps(routes)
        return ""

    monkeypatch.setattr(ovnk, "command", read)
    facts = ovnk.discover(plan)
    assert facts["underlay_ip"] == "198.51.100.4" and facts["underlay_mtu"] == 1500
    assert "example-machine" not in facts["machine_id"]
    routes.append({"dst": "10.130.1.0/24"})
    with pytest.raises(RuntimeError, match="overlaps host route"):
        ovnk.discover(plan)


@pytest.fixture
def host(plan, tmp_path, monkeypatch):
    """Simulate a two-NIC host, a system OVS datapath and active firewalld."""
    monkeypatch.setattr(ovnk, "STATE", tmp_path / "state.json")
    monkeypatch.setattr(ovnk, "NETNS", tmp_path / "netns")
    monkeypatch.setattr(ovnk, "IPV4_CONF", tmp_path / "conf")
    monkeypatch.setattr(ovnk, "interface_index", lambda dev: "34")
    ovnk.NETNS.mkdir()
    for device in ("br-int", "mgmt0"):
        ovnk.forwarding(device).parent.mkdir(parents=True)
        ovnk.forwarding(device).write_text("0\n")
    facts = {k: plan["host"][k] for k in ("machine_id", "underlay_ip", "underlay_mtu", "dns")}
    monkeypatch.setattr(ovnk, "discover", lambda _: facts)
    machine = SimpleNamespace(commands=[], bridge=None, busy=False, peer_route="ens3f0",
                              table=None, error=None, firewall=set(), occupied=False)
    ports = {"geneve0": 1}
    ports.update({p["veth"]: p["ofport"] for p in plan["host"]["pods"]})

    def fake_command(*args, stdin=None, **kwargs):
        machine.commands.append(args)
        if machine.error and machine.error in args:
            raise RuntimeError("simulated failure " + machine.error)
        if args[:4] == ("ip", "-j", "link", "show") and "dev" not in args:
            return "[]"
        if args[:5] == ("ip", "-j", "-4", "route", "get"):
            return json.dumps([{"dev": machine.peer_route if args[5] == "198.51.100.2" else "mgmt0"}])
        if args[:5] == ("ip", "-j", "-4", "route", "show"):
            return '[{"dev": "mgmt0"}]'
        if args[:3] == ("ip", "netns", "add"):
            (ovnk.NETNS / args[3]).touch()
        if args[:3] == ("ip", "netns", "del"):
            (ovnk.NETNS / args[3]).unlink()
        if args[:3] == ("ip", "netns", "pids"):
            return "123" if machine.busy else ""
        if args[0] == "ip" and "link" in args and "show" in args:
            return '[{"mtu":1400}]'
        if args[:2] == ("ovs-vsctl", "list-br"):
            return "br-int" if machine.bridge else ""
        if args[:2] == ("ovs-vsctl", "add-br"):
            machine.bridge = plan["owner"]
        if args[:3] == ("ovs-vsctl", "get", "Bridge"):
            return f'rickshaw\n"{machine.bridge}"'
        if args[:3] == ("ovs-vsctl", "get", "Interface"):
            return str(ports[args[3]]) if args[4] == "ofport" else "[]"
        if "del-br" in args:
            assert "external_ids:owner=" + machine.bridge in args
            machine.bridge = None
        if args[:2] == ("ovs-dpctl", "dump-conntrack") and machine.occupied:
            return "other entry"
        if args == ("nft", "-f", "-"):
            machine.table = stdin
        if args == ("nft", "list", "tables") and machine.table:
            return "table ip " + ovnk.nft_table(plan)
        if args[:3] == ("nft", "list", "table"):
            return machine.table
        if args[:3] == ("nft", "delete", "table"):
            machine.table = None
        if args == ("systemctl", "is-active", "firewalld"):
            return "active"
        if args[0] == "firewall-cmd":
            if args[1].startswith("--get-zone"):
                return "public"
            action, rule = args[2][2:].split("-", 1)
            if action == "query":
                return "yes" if rule in machine.firewall else "no"
            if action == "add":
                machine.firewall.add(rule)
            if action == "remove":
                machine.firewall.remove(rule)
        return ""

    monkeypatch.setattr(ovnk, "command", fake_command)
    return machine


def assert_clean(host):
    assert host.bridge is None and host.table is None
    assert not any(ovnk.NETNS.iterdir()) and not ovnk.STATE.exists()
    assert ovnk.forwarding("mgmt0").read_text() == "0\n"
    assert not host.firewall


def test_lifecycle(host, plan):
    assert ovnk.execute("preflight", plan) == {"egress": ["mgmt0"]}
    assert_clean(host)
    ovnk.execute("setup", plan)
    ovnk.execute("setup", plan)
    assert host.commands.count(("ip", "netns", "add", "rs-0123456789abcdef-1")) == 1
    assert 'iifname "br-int" oifname "mgmt0" ip saddr 10.128.0.0/24 ip daddr != 10.128.0.0/14' in host.table
    assert "ens3f0" not in host.table and ovnk.forwarding("mgmt0").read_text() == "1\n"
    assert any("options:csum=true" in args and "options:local_ip=198.51.100.1" in args for args in host.commands)
    assert any('source address="198.51.100.2"' in rule for rule in host.firewall)
    ovnk.execute("verify", plan)
    assert any(args[-2:] == ("1372", "10.128.1.2") for args in host.commands)
    assert any(args[-2:] == ("1372", "10.128.0.3") for args in host.commands)
    assert any(ovnk.PROBE in args and "192.0.2.1" in args for args in host.commands)
    host.error = "ethtool"
    assert "error" in ovnk.execute("snapshot", plan)["ethtool -k ens3f0"]
    for _ in range(2):
        ovnk.execute("cleanup", {"owner": plan["owner"]})
    assert_clean(host)
    flushes = [args for args in host.commands if "flush-conntrack" in args]
    assert len(flushes) == 4
    assert all("zone=64000" in args and args[-1].startswith("ct_nw_") for args in flushes)


def test_reject_wrong_route_and_bridge_before_mutation(host, plan):
    host.peer_route = "mgmt0"
    with pytest.raises(RuntimeError, match="instead of ens3f0"):
        ovnk.execute("setup", plan)
    assert_clean(host)
    host.bridge = "foreign"
    with pytest.raises(RuntimeError, match="Refusing to replace"):
        ovnk.execute("setup", plan)
    assert host.bridge == "foreign" and not any("add-br" in args for args in host.commands)


@pytest.mark.parametrize("error", ["add-port", "eth0", "add-flows"])
def test_rollback(host, plan, error):
    host.error = error
    with pytest.raises(RuntimeError, match="simulated failure"):
        ovnk.execute("setup", plan)
    assert_clean(host)


def test_existing_conntrack_untouched(host, plan):
    host.occupied = True
    with pytest.raises(RuntimeError, match="Conntrack zone 64000 already in use"):
        ovnk.execute("setup", plan)
    assert_clean(host)
    assert not any("flush-conntrack" in args for args in host.commands)


def test_retry_and_ownership(host, plan):
    ovnk.execute("setup", plan)
    with pytest.raises(RuntimeError, match="Another deployment"):
        ovnk.execute("cleanup", {"owner": "a" * 16})
    host.bridge = "foreign"
    with pytest.raises(RuntimeError, match="different ownership"):
        ovnk.execute("cleanup", plan)
    host.bridge = plan["owner"]
    host.busy = True
    with pytest.raises(RuntimeError, match="still in use"):
        ovnk.execute("cleanup", plan)
    host.busy = False
    host.error = "del-br"
    with pytest.raises(RuntimeError, match="simulated failure"):
        ovnk.execute("cleanup", plan)
    assert ovnk.STATE.exists()
    host.error = None
    ovnk.execute("cleanup", plan)
    assert_clean(host)
