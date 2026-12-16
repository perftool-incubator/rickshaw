# Direct IPv4 pod networking with remotehosts

The experimental `ovnk-emu` model gives each Podman benchmark engine its own
`eth0`. It approximates selected OVN-Kubernetes datapath operations on Linux
hosts. It uses a kernel OVS bridge, veth pairs, optional connection tracking
and Geneve between hosts. It has no Kubernetes or OVN control plane, Service
IP, Endpoints object, load balancing or DNAT. It does not reproduce the full
OVN logical pipeline, Geneve metadata, ACLs or network policy.

## Configure a run

Start from the [complete two-host runfile](../util/tests/JSON/ci-ovnk-emu.json).
Replace both hostnames and the physical underlay device names. A local
configuration can be checked from the Rickshaw checkout with
`python3 util/validate_run_file.py --json util/tests/JSON/ci-ovnk-emu.json`.
With this version of Rickshaw activated in Crucible, use
`crucible validate my-run.json` or MCP `prepare_run` for static validation
with installed benchmarks. MCP `validate_run` only checks the general run
schema and benchmark availability. Use `crucible run my-run.json` on the
prepared testbed.

Set defaults in `endpoints[].settings` and overrides in
`endpoints[].remotes[].config.settings`. Remote entries assign engine roles
and IDs through `engines`. A second entry for the same host can add engines.
Keep its network settings consistent. A profiler-only entry requires no
underlay. All profilers use host networking, including on overlay hosts.

| Setting | Default | Meaning |
| --- | --- | --- |
| `network` | `host` | `hostNetwork` is an alias. Select `ovnk-emu` with `osruntime` set to `podman`. |
| `underlay-interface` | Required for emulation | Host NIC for Geneve. Each host may choose its own name. |
| `overlay-cidr` | `10.128.0.0/14` | IPv4 network with room for one /24 per participating host. |
| `mtu-offset` | 100 | Subtract this many bytes from the smallest underlay MTU across hosts. |
| `pod-mtu` | Automatic | Overrides the offset. Allow at least 58 bytes of headroom on every host. |
| `geneve-port` | 6081 | Outer UDP destination port. |
| `geneve-checksum` | true | Explicit outer UDP checksum setting. Match the reference cluster when comparing offloads. |
| `enable-conntrack` | true | OVS zone 64000 lookup and new-flow commit. Disable for an A/B comparison. |
| `ovs-bridge` | `br-int` | Dedicated bridge created for this deployment. Must be free. |

Use one overlay per endpoint. The settings from `overlay-cidr` through
`ovs-bridge` must match on all participating hosts. Use the same network
for the entire benchmark instance, including any N:M contacts. Unrelated
benchmarks on different hosts may use host networking. Sorted hostnames
determine the /24s. Within each host the gateway uses .1 and up to 253
engines receive .2 through .254 in role and numeric ID order. One host
works for local connectivity checks. Only inter-host traffic exercises Geneve.

Server wrappers that normally use `ifname=eth0` on Kubernetes can retain
that setting. Leave the client address override unset to use the server's
Roadblock `svc` message. Select physical interfaces for host tools, IRQs,
offloads and NUMA placement. The example uses two paced iperf streams with
a per-stream rate. The endpoint does not select a benchmark or its rate.

The engine environment provides `RICKSHAW_NETWORK_MODEL`, `RICKSHAW_POD_IP`,
`RICKSHAW_POD_CIDR`, `RICKSHAW_POD_GW`, `RICKSHAW_POD_IFACE`,
`RICKSHAW_POD_MTU`, `RICKSHAW_UNDERLAY_IFACE` and `RICKSHAW_UNDERLAY_IP`.
These names are reserved in overlay engine environment settings.

## Host requirements and changes

Use dedicated RHEL test hosts with root SSH access, Python 3.9 or newer,
Podman, active `openvswitch`, the system datapath and Geneve kernel support,
`ovs-vsctl`, `ovs-ofctl`, `ovs-dpctl`, `ip`, `ping`, `nft` and `ethtool`.
Keep `geneve0`, the configured bridge and CT zone 64000 free. Each host needs
a distinct machine ID, one primary IPv4 on the chosen link, MTU at least
1280, and routes to peers over that link. Allow peer ICMP and the configured
Geneve port. Existing routes must not overlap the overlay.

Use a non-loopback controller IPv4 reachable on TCP 22 and 6379. Set
`controller-ip-address` explicitly when automatic discovery selects loopback.
Provide routable IPv4 DNS servers. A local resolver stub requires upstream
servers in `/run/systemd/resolve/resolv.conf` if the normal resolver file
contains only loopback addresses.

Rickshaw checks every host before creating the overlay. It installs a secure
OVS bridge with a pinned gateway MAC. Traffic to a peer subnet gets rewritten
Ethernet addresses, a TTL decrement and a deployment-specific tunnel ID.
Unmatched overlay destinations are dropped. External traffic passes through
the LOCAL port and a deployment-specific nftables table. Masquerade is
limited to the host's own pod subnet and the controller, DNS or default
egress interfaces. The helper enables per-interface IPv4 forwarding where
needed and records changes. With active firewalld it uses runtime bridge
and peer-specific Geneve exceptions. It leaves service enablement and
global IP forwarding unchanged. This configuration uses Netfilter even
when OVS connection tracking is disabled.

Before Podman starts, the endpoint probes controller TCP reachability,
MTU-sized IPv4 pings with fragmentation disabled and small UDP datagrams.
The UDP probe expects ICMP port unreachable from an empty destination
namespace. These checks can detect broken paths. They cannot verify tunnel
segmentation offload or prove equivalence to an OpenShift cluster.

## Validate a testbed

1. On a single host, assign both clients and servers with IDs `1-2` and set
   the benchmark IDs to `1-2`. Verify separate pod IPs, controller bootstrap,
   Roadblock synchronization and archive return.
2. Run across two hosts. Inspect both interfaces on each host for the selected
   Geneve UDP port. Confirm the tunnel uses only the underlay NIC, the inner
   destination is the advertised pod IP and benchmark traffic avoids SNAT.
   Check the kernel datapath hit, miss and lost counters after warm-up.
3. Compare a two-stream pair and multiple pairs. Sweep controlled offered
   rates, record achieved TX, delivered RX, loss, CPU and checksum errors
   at matched rates. Verify large UDP transfers and offloads separately.
   Compare tunnel metadata and CT recirculation with a reference trace before
   drawing conclusions about a cluster regression.
4. Exercise failed launch, interrupted SSH and a subsequent host-network
   baseline. Check for leftover namespaces, OVS state, firewall rules and
   changed forwarding settings.

Find `topology.json`, `preflight.json`, `verify.json`, setup and teardown
snapshots, and per-attempt before/after counters under
`run/sysinfo/endpoint/<endpoint-label>/ovnk-emu/` in the run directory.
Snapshots include OVS, nftables, driver and UDP diagnostics where available.
Use successive counter differences. Host counters can include unrelated traffic.
The run tags record the model, CT and checksum settings and the requested
MTU or offset. The topology file records the resolved MTU and deployment owner.

## Recovery after interruption

Normal cleanup runs after engine data transfer. An outer cleanup handler also
covers failed launches and early Roadblock exits. A host journal at
`/var/lib/rickshaw/ovnk-emu.json` prevents a new deployment from claiming an
interrupted one. An existing bridge is never reclaimed by its name alone.

If the endpoint died or a host remained unreachable, first confirm that the
recorded deployment has stopped. Match its owner in the host journal with
`topology.json`. Inspect and stop only that deployment's containers with the
label `rickshaw.ovnk-owner=<owner>`. Once those containers are removed, run
the [host helper](../endpoints/remotehosts/ovnk_host.py) as root on the
affected host with the matching owner, for example

```sh
printf '%s\n' '{"owner":"0123456789abcdef"}' | python3 ovnk_host.py cleanup
```

Replace the example owner with the actual 16 hexadecimal characters.
The helper refuses mismatched ownership or namespaces still in use.
Resolve the reported problem before retrying. Do not delete the journal
to bypass the check. After a controller crash also check the affected
run's remote configuration and shared data directories for residual files.
