"""Pure remotehosts network planning shared by the CLI, planner and endpoint."""

from ipaddress import IPv4Address, IPv4Network
import re


OPTIONS = {
    "overlay-cidr": "10.128.0.0/14",
    "mtu-offset": 100,
    "pod-mtu": None,
    "geneve-port": 6081,
    "geneve-checksum": True,
    "enable-conntrack": True,
    "ovs-bridge": "br-int",
}
METADATA = {
    "RICKSHAW_NETWORK_MODEL", "RICKSHAW_POD_IP", "RICKSHAW_POD_CIDR",
    "RICKSHAW_POD_GW", "RICKSHAW_POD_IFACE", "RICKSHAW_POD_MTU",
    "RICKSHAW_UNDERLAY_IFACE", "RICKSHAW_UNDERLAY_IP",
}


def _intervals(ids):
    """Keep large ranges compact until we have enforced the per-host limit."""
    for item in ids if isinstance(ids, list) else [ids]:
        for token in str(item).split("+"):
            start, _, end = token.partition("-")
            first, last = int(start), int(end or start)
            if last < first:
                raise ValueError(f"invalid engine ID range {token}")
            yield first, last


def _mac(ip):
    return "0a:58:" + ip.packed.hex(":")


def _check_contacts(document, overlay_ids, other_ids):
    # A benchmark instance can use all-to-all discovery or pair different
    # numeric IDs. Keep the entire instance on the same network.
    for endpoint in document["endpoints"]:
        if endpoint["type"] == "remotehosts":
            continue
        engines = endpoint.get("engines", endpoint)
        for role in ("client", "server"):
            other_ids.extend(_intervals(engines.get(role, [])))

    for bench in document["benchmarks"]:
        ids = list(_intervals(bench["ids"]))
        if (any(lo <= i <= hi for lo, hi in ids for i in overlay_ids)
                and any(lo <= end and start <= hi
                        for lo, hi in ids for start, end in other_ids)):
            raise ValueError(f"benchmark '{bench['name']}' cannot span ovnk-emu and other networks")


def uses_overlay(endpoint):
    """Check for opt-in without assuming endpoint schema validation has run."""
    def enabled(settings):
        return isinstance(settings, dict) and settings.get("network") == "ovnk-emu"

    if endpoint.get("type") != "remotehosts":
        return False
    if enabled(endpoint.get("settings")):
        return True
    remotes = endpoint.get("remotes")
    return isinstance(remotes, list) and any(
        isinstance(remote, dict) and isinstance(remote.get("config"), dict)
        and enabled(remote["config"].get("settings")) for remote in remotes
    )


def plan_network(document, owner="0000000000000000"):
    """Return one request per overlay host, or an empty mapping for host mode.

    Input has already passed endpoint schemas. An owner is assigned by the
    endpoint only at deployment. No DNS, SSH or runtime discovery happens here.
    """
    endpoints = [e for e in document["endpoints"] if e.get("type") == "remotehosts"]
    if not any(map(uses_overlay, endpoints)):
        return {}
    if len(endpoints) != 1:
        raise ValueError("ovnk-emu requires a single remotehosts endpoint")
    endpoint = endpoints[0]
    host_network = set()
    hosts = {}
    other_ids = []
    overlay_ids = set()
    seen = set()
    options = None
    for remote in endpoint.get("remotes", []):
        config = remote["config"]
        settings = {**endpoint.get("settings", {}), **config.get("settings", {})}
        host = config["host"]
        engines = [e for e in remote["engines"] if e["role"] != "profiler"]
        if not engines:
            continue
        if settings.get("network") != "ovnk-emu":
            host_network.add(host)
            other_ids.extend(interval for e in engines for interval in _intervals(e["ids"]))
            continue
        if settings.get("osruntime", "podman") != "podman":
            raise ValueError("network 'ovnk-emu' requires osruntime 'podman'")
        if settings.get("user", "root") != "root":
            raise ValueError(f"ovnk-emu requires root on {host}")
        interface = settings.get("underlay-interface")
        if not interface:
            raise ValueError(f"ovnk-emu requires underlay-interface on {host}")
        current = {key: settings.get(key, default) for key, default in OPTIONS.items()}
        if options is not None and current != options:
            conflicts = ", ".join(k for k in current if current[k] != options[k])
            raise ValueError(f"conflicting ovnk-emu settings on {host}: {conflicts}")
        options = current
        if interface in {"lo", "all", "default"} or options["ovs-bridge"] in {"lo", "all", "default", "geneve0"}:
            raise ValueError("invalid device name for ovnk-emu")
        if interface == options["ovs-bridge"]:
            raise ValueError(f"underlay-interface and ovs-bridge must differ on {host}")
        for var in settings.get("podman-settings", {}).get("env-vars", []):
            if (var["var"] in METADATA or "=" in var["var"]
                    or any(c in var["var"] + var["value"] for c in "\r\n")):
                raise ValueError("reserved or invalid ovnk-emu environment variable")
        controller = settings.get("controller-ip-address")
        item = hosts.setdefault(host, {"interface": interface, "controller": controller, "engines": []})
        if (interface, controller) != (item["interface"], item["controller"]):
            raise ValueError(f"conflicting ovnk-emu interface or controller on repeated host {host}")
        for engine in engines:
            for start, end in _intervals(engine["ids"]):
                if len(item["engines"]) + end - start + 1 > 253:
                    raise ValueError(f"ovnk-emu allows at most 253 engines per host ({host})")
                for eid in range(start, end + 1):
                    key = (engine["role"], eid)
                    if key in seen:
                        raise ValueError(f"duplicate ovnk-emu engine {key[0]}-{key[1]}")
                    seen.add(key)
                    overlay_ids.add(eid)
                    item["engines"].append(key)
    if not hosts:
        return {}
    if host_network.intersection(hosts):
        raise ValueError("conflicting network models on a repeated host")
    if not re.fullmatch("[a-f0-9]{16}", owner):
        raise ValueError("invalid network owner")
    _check_contacts(document, overlay_ids, other_ids)
    network = IPv4Network(options["overlay-cidr"])
    if network.prefixlen > 24 or len(hosts) > network.num_addresses // 256:
        raise ValueError("overlay-cidr must provide one /24 per ovnk-emu host")
    if any(network.overlaps(IPv4Network(cidr)) for cidr in
           ("0.0.0.0/8", "127.0.0.0/8", "169.254.0.0/16", "224.0.0.0/3")):
        raise ValueError("overlay-cidr must contain usable IPv4 unicast addresses")

    plan = {}
    for name, subnet in zip(sorted(hosts), network.subnets(new_prefix=24)):
        item = hosts[name]
        try:
            management_ip = IPv4Address(name)
        except ValueError:
            management_ip = None
        if management_ip is not None and management_ip in network:
            raise ValueError(f"management address on {name} overlaps {network}")
        if item["controller"] is not None:
            ip = IPv4Address(item["controller"])
            if ip.is_loopback or ip.is_unspecified or ip.is_multicast or ip in network:
                raise ValueError(f"ovnk-emu requires a reachable controller outside {network} on {name}")
        pods = []
        for index, (role, eid) in enumerate(sorted(item["engines"]), 1):
            ip = subnet[index + 1]
            pods.append({
                "name": f"{role}-{eid}", "ip": str(ip), "mac": _mac(ip),
                "ofport": 10 + index, "veth": f"rs{owner[:8]}{index}",
                "netns": f"rs-{owner}-{index}",
            })
        plan[name] = {
            "owner": owner, "controller": item["controller"], "options": options,
            "host": {"interface": item["interface"], "subnet": str(subnet),
                     "gateway": str(subnet[1]), "mac": _mac(subnet[1]), "pods": pods},
        }
    return plan
