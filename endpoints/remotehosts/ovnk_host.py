"""Standalone host helper for the remotehosts IPv4 OVN-K emulation model.

Run as root with `python3 ovnk_host.py ACTION < host-plan.json`. Each call
returns one JSON object, or a diagnostic on stderr and a nonzero status.
Run discover on each machine, merge discovery into the host plan, then
run preflight everywhere before setup anywhere. Run verify after all setups.
Snapshot collects best-effort diagnostics. Stop the engines before cleanup.

Setup journals ownership on the host. If the controller dies, confirm that
the run has stopped, remove its containers and invoke cleanup with just
{"owner": "<deployment id>"} on stdin. Never reclaim a different deployment.
"""

import fcntl
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile


STATE = Path("/var/lib/rickshaw/ovnk-emu.json")
NETNS = Path("/run/netns")
IPV4_CONF = Path("/proc/sys/net/ipv4/conf")
ZONE = 64000
TUNNEL = 1


def command(*args, stdin=None, allowed=(0,)):
    """No shell interpolation. Bound each external command, including OVSDB waits."""
    result = subprocess.run(args, input=stdin, capture_output=True, text=True, timeout=30)
    if result.returncode not in allowed:
        reason = (result.stderr or result.stdout).strip()
        raise RuntimeError(f"{' '.join(args)} failed ({result.returncode}): {reason}")
    return result.stdout.strip()


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def device(name):
    # Also used in nft syntax, sysctl paths and OVSDB expressions.
    require(re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,14}", name)
            and name not in {"all", "default", "lo"}, f"Invalid network device {name!r}")
    return name


def nameservers():
    """Replace loopback stubs with actual resolvers usable inside an IPv4 pod."""
    for path in (Path("/etc/resolv.conf"), Path("/run/systemd/resolve/resolv.conf")):
        if not path.exists():
            continue
        addresses = []
        for line in path.read_text().splitlines():
            fields = line.split()
            if len(fields) >= 2 and fields[0] == "nameserver":
                address = ipaddress.ip_address(fields[1])
                if address.version == 4 and not (address.is_loopback or address.is_unspecified):
                    addresses.append(str(address))
        if addresses:
            return addresses
    raise RuntimeError("No IPv4 nameservers usable from an isolated network namespace")


def discover(plan):
    """Read the link, routing and DNS state without creating any host resources."""
    require(os.geteuid() == 0, "ovnk-emu requires root on the remote host")
    for binary in ("ovs-vsctl", "ovs-ofctl", "ovs-dpctl", "ip", "nft", "ethtool",
                   "podman", "systemctl", "ping"):
        require(shutil.which(binary), f"ovnk-emu requires {binary}")
    command("systemctl", "is-active", "openvswitch")
    if not Path("/sys/module/vport_geneve").exists():
        command("modprobe", "--dry-run", "vport_geneve")

    interface = device(plan["host"]["interface"])
    link, = json.loads(command("ip", "-j", "link", "show", "dev", interface))
    addr_info, = json.loads(command("ip", "-j", "-4", "addr", "show", "dev", interface))
    require("UP" in link["flags"] and ("LOWER_UP" in link["flags"] or link.get("operstate") == "UP")
            and link["mtu"] >= 1280, f"{interface} must be up with MTU >= 1280")
    addresses = [a["local"] for a in addr_info["addr_info"]
                 if a["scope"] == "global" and not a.get("secondary")]
    require(len(addresses) == 1, f"{interface} needs one primary IPv4 address")
    overlay = ipaddress.IPv4Network(plan["options"]["overlay-cidr"])
    dns = nameservers()
    for ip in [plan["controller"], addresses[0], *dns]:
        addr = ipaddress.IPv4Address(ip)
        require(not addr.is_loopback and not addr.is_unspecified and addr not in overlay,
                f"Unusable controller, underlay or DNS address {ip} for overlay {overlay}")
    routes = json.loads(command("ip", "-j", "-4", "route", "show", "table", "all"))
    for route in routes:
        dst = route.get("dst", "default")
        if dst not in {"default", "0.0.0.0/0"}:
            require(not overlay.overlaps(ipaddress.IPv4Network(dst)),
                    f"Overlay {overlay} overlaps host route {dst}")

    return {"underlay_ip": addresses[0], "underlay_mtu": link["mtu"], "dns": dns,
            "machine_id": hashlib.sha256(Path("/etc/machine-id").read_bytes()).hexdigest()}


def preflight(plan):
    host, opts = plan["host"], plan["options"]
    facts = discover(plan)
    require(all(host[k] == v for k, v in facts.items()), "Host network changed after discovery")
    require(68 <= plan["mtu"] <= host["underlay_mtu"] - 58, "Unsafe pod MTU")
    bridge = device(opts["ovs-bridge"])
    links = {item["ifname"] for item in json.loads(command("ip", "-j", "link", "show"))}
    require(bridge not in links and bridge not in command("ovs-vsctl", "list-br").splitlines(),
            f"Refusing to replace existing bridge or interface {bridge}")
    interfaces = command("ovs-vsctl", "--format=csv", "--no-headings", "--columns=name",
                         "list", "Interface").splitlines()
    require("geneve0" not in links and "geneve0" not in interfaces and bridge != "geneve0",
            "geneve0 must be free for the tunnel")
    require(bridge not in interfaces, f"OVS interface {bridge} already exists")
    if opts["enable-conntrack"] and "system@ovs-system" in command("ovs-dpctl", "dump-dps").splitlines():
        check_zone()
    for pod in host["pods"]:
        require(device(pod["veth"]) not in links and pod["veth"] not in interfaces,
                f"{pod['veth']} already exists")
        require(re.fullmatch(r"rs-[0-9a-f]{16}-[0-9]+", pod["netns"])
                and plan["owner"] in pod["netns"] and not (NETNS / pod["netns"]).exists(),
                f"Invalid or occupied namespace {pod['netns']}")
    for peer in plan["peers"]:
        address = peer["underlay_ip"]
        for source in ((), ("from", host["underlay_ip"])):
            route, = json.loads(command("ip", "-j", "-4", "route", "get", address, *source))
            require(route["dev"] == host["interface"],
                    f"Peer {address} uses {route['dev']} instead of {host['interface']}")
        command("ping", "-n", "-c", "1", "-W", "3", "-I", host["underlay_ip"], address)
    devices = egress_devices(plan)
    command("nft", "-c", "-f", "-", stdin=nft_rules(plan, devices))
    return {"egress": devices}


def check_zone():
    require(not command("ovs-dpctl", "dump-conntrack", "system@ovs-system", f"zone={ZONE}"),
            f"Conntrack zone {ZONE} already in use")


def egress_devices(plan):
    devices = set()
    for address in [plan["controller"], *plan["host"]["dns"]]:
        route, = json.loads(command("ip", "-j", "-4", "route", "get", address))
        if route["dev"] != "lo":
            devices.add(device(route["dev"]))
    for route in json.loads(command("ip", "-j", "-4", "route", "show", "default")):
        if "dev" in route:
            devices.add(device(route["dev"]))
    return sorted(devices)


def flows(plan):
    """Only local pod ingress can reach the remote routing or egress fallback."""
    host, opts = plan["host"], plan["options"]
    vni = int(plan["owner"][:6], 16) or 1
    track = "resubmit(,1)"
    if opts["enable-conntrack"]:
        # ct(table=...) recirculates after lookup. Only valid new flows
        # need a commit. Established and related traffic can go straight on.
        track = f"ct(zone={ZONE},table=2)"
        yield "table=2,priority=110,ip,ct_state=+trk+inv,actions=drop"
        yield f"table=2,priority=100,ip,ct_state=+trk+new,actions=ct(commit,zone={ZONE}),resubmit(,1)"
        yield "table=2,priority=90,ip,ct_state=+trk,actions=resubmit(,1)"
    yield f"table=0,priority=100,ip,in_port=LOCAL,nw_dst={host['subnet']},actions=ct_clear,{track}"
    for peer in plan["peers"]:
        yield (f"table=0,priority=100,ip,in_port={TUNNEL},tun_id={vni},tun_src={peer['underlay_ip']},"
               f"tun_dst={host['underlay_ip']},"
               f"nw_src={peer['subnet']},nw_dst={host['subnet']},actions={track}")
        yield (f"table=1,priority=100,ip,nw_src={host['subnet']},nw_dst={peer['subnet']},"
               f"actions=mod_dl_src:{peer['mac']},load:0x0a58->NXM_OF_ETH_DST[32..47],"
               "move:NXM_OF_IP_DST[]->NXM_OF_ETH_DST[0..31],dec_ttl,"
               f"set_field:{vni}->tun_id,set_field:{peer['underlay_ip']}->tun_dst,output:{TUNNEL}")

    # Neither unallocated overlay destinations nor tunnel ingress can reach SNAT.
    yield f"table=1,priority=90,ip,nw_dst={opts['overlay-cidr']},actions=drop"
    yield f"table=1,priority=50,ip,nw_src={host['subnet']},actions=ct_clear,output:LOCAL"
    yield f"table=0,priority=100,arp,arp_tpa={host['gateway']},actions=output:LOCAL"
    yield f"table=0,priority=110,arp,in_port={TUNNEL},actions=drop"
    for pod in host["pods"]:
        port, ip = pod["ofport"], pod["ip"]
        yield f"table=0,priority=100,arp,arp_tpa={ip},actions=output:{port}"
        yield f"table=0,priority=100,ip,in_port={port},nw_src={ip},actions={track}"
        yield f"table=1,priority=110,ip,nw_dst={ip},actions=mod_dl_dst:{pod['mac']},output:{port}"


def nft_table(plan):
    return "rickshaw_ovnk_" + plan["owner"]


def nft_rules(plan, devices):
    """Only pod traffic leaving a management egress can match masquerade."""
    bridge = device(plan["options"]["ovs-bridge"])
    subnet = ipaddress.IPv4Network(plan["host"]["subnet"])
    overlay = ipaddress.IPv4Network(plan["options"]["overlay-cidr"])
    table = nft_table(plan)
    rules = [f"create table ip {table} {{", f' comment "rickshaw-{plan["owner"]}"',
             " chain postrouting {", "  type nat hook postrouting priority srcnat; policy accept;"]
    for dev in devices:
        rules.append(f'  iifname "{bridge}" oifname "{device(dev)}" ip saddr {subnet} '
                     f'ip daddr != {overlay} counter masquerade')
    rules += [" }", " chain forward {",
              "  type filter hook forward priority filter - 10; policy accept;"]
    for dev in devices:
        rules += [f'  iifname "{bridge}" oifname "{dev}" ip saddr {subnet} ip daddr != {overlay} accept',
                  f'  iifname "{dev}" oifname "{bridge}" ip daddr {subnet} ct state established,related accept']
        if forwarding(dev).read_text().strip() == "0":
            # Enabling forwarding on a formerly host-only NIC must not
            # enable unrelated traffic through the host.
            rules.append(f'  iifname "{dev}" drop')
    rules += [f'  iifname "{bridge}" drop', f'  oifname "{bridge}" drop', " }",
              " chain input {", "  type filter hook input priority filter - 10; policy accept;"]
    # Constrain the runtime firewalld bridge assignment to control traffic.
    controller = ipaddress.IPv4Address(plan["controller"])
    rules.append(f'  iifname "{bridge}" ip daddr {controller} tcp dport {{ 22, 6379 }} accept')
    for dns in plan["host"]["dns"]:
        rules.append(f'  iifname "{bridge}" ip daddr {ipaddress.IPv4Address(dns)} '
                     'meta l4proto { tcp, udp } th dport 53 accept')
    return "\n".join(rules + [f'  iifname "{bridge}" drop', " }", "}", ""])


def forwarding(dev):
    return IPV4_CONF / device(dev) / "forwarding"


def save(state):
    """Persist ownership before changing host state, atomically across SSH loss."""
    with tempfile.NamedTemporaryFile(mode="w", dir=STATE.parent, delete=False) as tmp:
        json.dump(state, tmp)
        tmp.flush()
        os.fsync(tmp.fileno())
    os.replace(tmp.name, STATE)


def firewall(state):
    if command("systemctl", "is-active", "firewalld", allowed=(0, 3, 4)) != "active":
        return
    plan = state["plan"]
    host, opts = plan["host"], plan["options"]
    changes = [("trusted", "interface=" + opts["ovs-bridge"])]
    if plan["peers"]:
        zone = command("firewall-cmd", "--get-zone-of-interface=" + host["interface"], allowed=(0, 2))
        if zone in ("no zone", ""):
            zone = command("firewall-cmd", "--get-default-zone")
        for peer in plan["peers"]:
            changes.append((zone, 'rich-rule=rule family="ipv4" '
                            f'source address="{peer["underlay_ip"]}" destination address="{host["underlay_ip"]}" '
                            f'port port="{opts["geneve-port"]}" protocol="udp" accept'))
    for zone, item in changes:
        args = ("firewall-cmd", "--zone=" + zone)
        if command(*args, "--query-" + item, allowed=(0, 1)) == "yes":
            continue
        state["firewall"].append((zone, item))
        save(state)
        command(*args, "--add-" + item)


def port(bridge, name, number, *settings):
    command("ovs-vsctl", "add-port", bridge, name, "--", "set", "Interface", name,
            f"ofport_request={number}", *settings)
    # A successful OVSDB transaction does not imply datapath creation succeeded.
    actual = command("ovs-vsctl", "get", "Interface", name, "ofport")
    error = command("ovs-vsctl", "get", "Interface", name, "error")
    require(actual == str(number) and error == "[]",
            f"Failed to attach {name}, expected ofport {number}, got {actual}, error {error}")


def check_mtu(mtu, dev, *ns):
    link, = json.loads(command("ip", *ns, "-j", "link", "show", "dev", dev))
    require(link["mtu"] == mtu, f"{dev} has MTU {link['mtu']}, expected {mtu}")


def setup(state):
    plan = state["plan"]
    host, opts = plan["host"], plan["options"]
    bridge, mtu = opts["ovs-bridge"], str(plan["mtu"])
    devices = preflight(plan)["egress"]
    save(state)
    command("ovs-vsctl", "add-br", bridge, "--", "set", "Bridge", bridge,
            "fail_mode=secure", "datapath_type=system", "protocols=OpenFlow13",
            "external_ids:managed-by=rickshaw", "external_ids:owner=" + plan["owner"],
            "other_config:hwaddr=" + json.dumps(host["mac"]),
            "--", "set", "Interface", bridge, "mtu_request=" + mtu)
    command("ip", "link", "set", "dev", bridge, "mtu", mtu, "up")
    command("ip", "addr", "add", host["gateway"] + "/24", "dev", bridge)
    port(bridge, "geneve0", TUNNEL, "type=geneve", "options:local_ip=" + host["underlay_ip"],
         "options:remote_ip=flow", "options:key=flow", f"options:dst_port={opts['geneve-port']}",
         "options:csum=" + str(opts["geneve-checksum"]).lower())
    if opts["enable-conntrack"]:
        check_zone()

    for pod in host["pods"]:
        ns, veth = pod["netns"], pod["veth"]
        state["netns"][ns] = None
        save(state)
        command("ip", "netns", "add", ns)
        state["netns"][ns] = (NETNS / ns).stat().st_ino
        save(state)
        command("ip", "link", "add", veth, "type", "veth", "peer", "name", "eth0", "netns", ns)
        command("ip", "link", "set", "dev", veth, "mtu", mtu, "up")
        port(bridge, veth, pod["ofport"], "external_ids:engine=" + pod["name"])
        command("ip", "-n", ns, "link", "set", "dev", "lo", "up")
        command("ip", "-n", ns, "link", "set", "dev", "eth0", "address", pod["mac"], "mtu", mtu, "up")
        command("ip", "-n", ns, "addr", "add", pod["ip"] + "/24", "dev", "eth0")
        command("ip", "-n", ns, "route", "add", "default", "via", host["gateway"], "dev", "eth0")
        check_mtu(plan["mtu"], veth)
        check_mtu(plan["mtu"], "eth0", "-n", ns)
    check_mtu(plan["mtu"], bridge)

    # Install filters before enabling forwarding and changing runtime zones.
    command("nft", "-f", "-", stdin=nft_rules(plan, devices))
    for dev in devices:
        if forwarding(dev).read_text().strip() == "0":
            state["forwarding"][dev] = interface_index(dev)
            save(state)
            forwarding(dev).write_text("1\n")
    forwarding(bridge).write_text("1\n")
    firewall(state)
    state["flows"] = True
    save(state)
    command("ovs-ofctl", "-O", "OpenFlow13", "add-flows", bridge, "-", stdin="\n".join(flows(plan)) + "\n")
    state["ready"] = True
    save(state)
    return {"egress": devices}


def interface_index(dev):
    return (Path("/sys/class/net") / device(dev) / "ifindex").read_text().strip()


# The destination namespaces have no listeners before podman create. A returned
# ICMP port-unreachable proves delivery to the peer UDP stack, unlike send().
# This is a small-datagram smoke test only. It does not validate segmentation.
PROBE = """
import socket, sys
for port in (22, 6379):
    socket.create_connection((sys.argv[1], port), timeout=3).close()
for destination in sys.argv[2:]:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(3)
        sock.connect((destination, 9))
        sock.send(bytes(64))
        try:
            sock.recv(64)
        except ConnectionRefusedError:
            continue
        raise RuntimeError('Unexpected UDP listener on ' + destination)
"""


def verify(plan):
    pods = plan["host"]["pods"]
    for i, pod in enumerate(pods):
        targets = []
        if len(pods) > 1:
            targets.append(pods[(i + 1) % len(pods)]["ip"])
        if i == 0:
            targets.extend(peer["pod_ip"] for peer in plan["peers"])
        ns = ("ip", "netns", "exec", pod["netns"])
        for target in targets:
            command(*ns, "ping", "-n", "-c", "1", "-W", "3", "-M", "do",
                    "-s", str(plan["mtu"] - 28), target)
        command(*ns, sys.executable, "-c", PROBE, plan["controller"], *targets)
    return {"verified": [pod["name"] for pod in pods]}


def snapshot(plan, counters_only=False):
    bridge, dev = plan["options"]["ovs-bridge"], plan["host"]["interface"]
    commands = [
        ("ovs-dpctl", "-s", "show"), ("ethtool", "-S", dev), ("nstat", "-az", "Udp*"),
        ("nft", "list", "table", "ip", nft_table(plan)),
        ("ovs-ofctl", "-O", "OpenFlow13", "dump-ports", bridge),
    ]
    if not counters_only:
        commands.extend([
            ("uname", "-r"), ("modinfo", "-n", "openvswitch"), ("modinfo", "-n", "vport_geneve"),
            ("rpm", "-qf", shutil.which("ovs-vsctl") or "/usr/bin/ovs-vsctl"),
            ("ovs-vsctl", "--version"), ("ovs-vsctl", "show"),
            ("ip", "addr", "show", "dev", bridge), ("ip", "-d", "link", "show", "type", "geneve"),
            ("ethtool", "-k", dev), ("ethtool", "-i", dev),
            ("ovs-ofctl", "-O", "OpenFlow13", "dump-flows", bridge),
            ("ovs-ofctl", "-O", "OpenFlow13", "dump-ports-desc", bridge),
        ])
    for pod in plan["host"]["pods"]:
        commands.append(("ip", "netns", "exec", pod["netns"], "nstat", "-az", "Udp*"))
    diagnostics = {}
    for args in commands:
        try:
            diagnostics[" ".join(args)] = command(*args)
        except (RuntimeError, OSError, subprocess.TimeoutExpired) as exc:
            diagnostics[" ".join(args)] = {"error": str(exc)}
    return diagnostics


def cleanup(state):
    """Reclaim the recorded deployment only. Keep the journal on any failure."""
    plan = state["plan"]
    bridge, owner = plan["options"]["ovs-bridge"], plan["owner"]
    exists = bridge in command("ovs-vsctl", "list-br").splitlines()
    ownership = ("external_ids:managed-by=rickshaw", "external_ids:owner=" + owner)
    if exists:
        ids = command("ovs-vsctl", "get", "Bridge", bridge,
                      "external_ids:managed-by", "external_ids:owner")
        require([val.strip('"') for val in ids.splitlines()] == ["rickshaw", owner],
                f"Refusing to remove bridge {bridge} with different ownership")
    for ns, inode in state["netns"].items():
        path = NETNS / ns
        if path.exists():
            require(path.stat().st_ino == inode, f"Namespace {ns} ownership is uncertain")
            require(not command("ip", "netns", "pids", ns), f"Namespace {ns} still in use")
            command("ip", "netns", "del", ns)
    for dev, index in state["forwarding"].items():
        require(interface_index(dev) == index, f"Interface {dev} changed during deployment")
        forwarding(dev).write_text("0\n")
    for zone, item in reversed(state["firewall"]):
        args = ("firewall-cmd", "--zone=" + zone)
        if command(*args, "--query-" + item, allowed=(0, 1)) == "yes":
            command(*args, "--remove-" + item)
    if exists:
        if state["flows"] and plan["options"]["enable-conntrack"]:
            # Stop further ingress before removing the deployment's CT entries.
            # No zone-wide flush, even if the zone was empty at setup.
            command("ovs-ofctl", "-O", "OpenFlow13", "del-flows", bridge)
            for pod in plan["host"]["pods"]:
                for key in ("ct_nw_src", "ct_nw_dst"):
                    command("ovs-dpctl", "flush-conntrack", "system@ovs-system",
                            f"zone={ZONE}", f"{key}={pod['ip']}")
        command("ovs-vsctl", "--timeout=5", "wait-until", "Bridge", bridge, *ownership,
                "--", "del-br", bridge)
    table = nft_table(plan)
    if f"table ip {table}" in command("nft", "list", "tables").splitlines():
        require(f'comment "rickshaw-{owner}"' in command("nft", "list", "table", "ip", table),
                f"Refusing to remove nft table {table} with different ownership")
        command("nft", "delete", "table", "ip", table)
    STATE.unlink()
    return {}


def execute(action, plan):
    require(re.fullmatch("[0-9a-f]{16}", plan["owner"]), "Invalid deployment owner")
    if action in ("discover", "preflight"):
        require(not STATE.exists(), f"Existing ovnk-emu deployment recorded in {STATE}")
        return discover(plan) if action == "discover" else preflight(plan)

    # The lock covers individual actions. The journal reserves the machine
    # between SSH sessions, including after a controller crash.
    STATE.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with STATE.with_suffix(".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if STATE.exists():
            state = json.loads(STATE.read_text())
            require(state["plan"]["owner"] == plan["owner"],
                    f"Another deployment owns this machine, see {STATE}")
            if action == "cleanup":
                return cleanup(state)
            require(plan == state["plan"] and state["ready"], "Incomplete or mismatched deployment")
            if action == "verify":
                return verify(plan)
            if action in ("snapshot", "counters"):
                return snapshot(plan, counters_only=action == "counters")
            if action == "setup":
                return {}
        elif action == "cleanup":
            return {}
        elif action == "setup":
            state = {"plan": plan, "netns": {}, "firewall": [], "forwarding": {},
                     "ready": False, "flows": False}
            try:
                return setup(state)
            except Exception:
                if STATE.exists():
                    cleanup(state)
                raise
        raise RuntimeError(f"Unknown action or missing deployment for {action}")


if __name__ == "__main__":
    try:
        print(json.dumps(execute(sys.argv[1], json.load(sys.stdin))))
    except Exception as error:
        sys.exit(f"ovnk-emu: {error}")
