"""Coordinate ovnk-emu hosts through the endpoint's existing SSH connections."""

from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from ipaddress import IPv4Address
import json
import logging
from pathlib import Path
import re
import shlex
from threading import Lock

logger = logging.getLogger(__name__)


class Overlay:
    """One deployment. All hosts finish each phase before the next starts."""

    def __init__(self, plan, connect, local_dir, remote_dir, remote_data, timeout):
        self.plan = plan
        self.connect = connect
        self.owner = next(iter(plan.values()))["owner"]
        self.label = "rickshaw.ovnk-owner=" + self.owner
        self.directory = Path(local_dir) / "ovnk-emu"
        self.remote_dir = remote_dir
        self.remote_data = remote_data
        self.script = f"{remote_dir}/ovnk-{self.owner}.py"
        self.request_file = f"{remote_dir}/ovnk-{self.owner}.json"
        self.timeout = timeout
        self.staged = set()
        self.attempted = set()
        self.launched = {}
        self.launch_lock = Lock()

    def _invoke(self, con, action):
        cmd = shlex.join(["python3", self.script, action])
        timeout = min(30, self.timeout) if action in ("snapshot", "counters") else self.timeout
        result = con.run(cmd + " < " + shlex.quote(self.request_file),
                         hide=True, warn=True, timeout=timeout)
        if result.exited:
            raise RuntimeError(f"{action} failed: {result.stderr.strip()}")
        return json.loads(result.stdout)

    def _action(self, name, action):
        with self.connect(name) as con:
            if action == "discover":
                con.put(str(Path(__file__).with_name("ovnk_host.py")), self.script)
            # Invoke reads file-like stdin one byte per polling interval.
            # Transfer the JSON in bulk, then reuse the final plan through cleanup.
            if action in ("discover", "preflight"):
                con.put(BytesIO(json.dumps(self.plan[name]).encode()), self.request_file)
            return self._invoke(con, action)

    def _parallel(self, names, function, *, optional=False):
        """Join even failed phases before cleanup so late workers cannot race it."""
        if not names:
            return {}
        results = {}
        failed = []
        with ThreadPoolExecutor(max_workers=min(32, len(names))) as workers:
            jobs = {name: workers.submit(function, name) for name in sorted(names)}
            for name, job in jobs.items():
                try:
                    results[name] = job.result()
                except Exception as exc:
                    logger.error("ovnk-emu on %s: %s", name, exc)
                    failed.append(name)
        if failed and not optional:
            raise RuntimeError("ovnk-emu failed on " + ", ".join(failed))
        return results

    def _phase(self, action, *, optional=False):
        logger.info("ovnk-emu phase %s on %d hosts", action, len(self.plan))
        return self._parallel(self.plan, lambda name: self._action(name, action), optional=optional)

    def _resolve(self, facts):
        for key in ("machine_id", "underlay_ip"):
            if len({host[key] for host in facts.values()}) != len(self.plan):
                raise ValueError(f"ovnk-emu hosts have duplicate {key}, check host aliases")
        options = next(iter(self.plan.values()))["options"]
        underlay_mtu = min(host["underlay_mtu"] for host in facts.values())
        mtu = options["pod-mtu"] or underlay_mtu - options["mtu-offset"]
        if not 68 <= mtu <= underlay_mtu - 58:
            raise ValueError(f"ovnk-emu pod MTU {mtu} is unsafe for underlay MTU {underlay_mtu}")
        for name, request in self.plan.items():
            host = request["host"]
            host.update(facts[name])
            host["dns"] = [str(IPv4Address(addr)) for addr in host["dns"]]
            request["mtu"] = mtu
            request["peers"] = [
                {"subnet": peer["host"]["subnet"], "mac": peer["host"]["mac"],
                 "underlay_ip": facts[other]["underlay_ip"], "pod_ip": peer["host"]["pods"][0]["ip"]}
                for other, peer in self.plan.items() if other != name
            ]

    def _save(self, filename, data):
        (self.directory / filename).write_text(json.dumps(data, indent=2, sort_keys=True) + "\n",
                                              encoding="utf-8")

    def prepare(self):
        self.directory.mkdir(parents=True, exist_ok=True)
        self.staged.update(self.plan)
        self._resolve(self._phase("discover"))
        self._save("topology.json", {
            name: {**request, "host": {k: v for k, v in request["host"].items() if k != "machine_id"}}
            for name, request in self.plan.items()
        })
        self._save("preflight.json", self._phase("preflight"))
        # Record intent before dispatch. A broken connection can lose the
        # response after the host has already applied the change.
        self.attempted.update(self.plan)
        self._phase("setup")
        self.snapshot("setup")
        self._save("verify.json", self._phase("verify"))

    def snapshot(self, label, *, counters_only=False):
        if not self.attempted:
            return
        filename = re.sub(r"[^a-zA-Z0-9._-]", "-", label) + ".json"
        try:
            action = "counters" if counters_only else "snapshot"
            self._save(filename, self._phase(action, optional=True))
        except OSError as exc:
            logger.warning("Could not archive ovnk-emu %s: %s", label, exc)

    def attachment(self, name, engine, role):
        """Return Podman arguments and environment for one engine."""
        args = ["--label=" + self.label]
        if role == "profiler" or name not in self.plan:
            return ["--net=host", *args], {}
        request = self.plan[name]
        host = request["host"]
        pod = next(p for p in host["pods"] if p["name"] == engine)
        args.append("--network=ns:/var/run/netns/" + pod["netns"])
        args.extend("--dns=" + address for address in host["dns"])
        return args, {
            "RICKSHAW_NETWORK_MODEL": "ovnk-emu",
            "RICKSHAW_POD_IP": pod["ip"],
            "RICKSHAW_POD_CIDR": pod["ip"] + "/24",
            "RICKSHAW_POD_GW": host["gateway"],
            "RICKSHAW_POD_IFACE": "eth0",
            "RICKSHAW_POD_MTU": str(request["mtu"]),
            "RICKSHAW_UNDERLAY_IFACE": host["interface"],
            "RICKSHAW_UNDERLAY_IP": host["underlay_ip"],
        }

    def env_file(self, name, engine):
        """Register the remote file before upload, including partial launches."""
        path = f"{self.remote_dir}/{self.owner}_{engine}_env.txt"
        with self.launch_lock:
            self.launched.setdefault(name, set()).add(path)
        return path

    def _cleanup_host(self, name):
        with self.connect(name) as con:
            if name in self.launched:
                # Even if create/start lost its SSH response or log collection
                # failed, only remove this deployment's labelled containers.
                containers = con.run("podman ps -aq --no-trunc --filter label=" + self.label,
                                     hide=True, warn=False, timeout=self.timeout).stdout.split()
                if containers:
                    if not all(re.fullmatch("[a-f0-9]{64}", cid) for cid in containers):
                        raise RuntimeError("unexpected podman container IDs")
                    con.run(shlex.join(["podman", "rm", "--force", "--ignore", *containers]),
                            hide=True, warn=False, timeout=self.timeout)
                # Bootstrap also writes two files in this run's shared mount.
                files = [*sorted(self.launched[name]), f"{self.remote_data}/rickshaw_ssh_id",
                         f"{self.remote_data}/rickshaw-settings.json.xz"]
                con.run(shlex.join(["rm", "-f", "--", *files]), hide=True, warn=False, timeout=self.timeout)
            if name in self.attempted:
                self._invoke(con, "cleanup")
                # Losing the SSH response for the final file removal must
                # not require the (possibly deleted) helper on the next retry.
                with self.launch_lock:
                    self.attempted.discard(name)
            if name in self.staged:
                con.run(shlex.join(["rm", "-f", "--", self.script, self.request_file]),
                        hide=True, warn=False, timeout=self.timeout)

    def cleanup(self):
        """Retry only hosts whose cleanup was not acknowledged."""
        names = self.staged | self.launched.keys()
        done = self._parallel(names, self._cleanup_host, optional=True)
        self.staged.difference_update(done)
        self.attempted.difference_update(done)
        for name in done:
            self.launched.pop(name, None)
        if len(done) != len(names):
            logger.error("Incomplete ovnk-emu cleanup for owner %s on %s",
                         self.owner, ", ".join(sorted(names.difference(done))))
            return 1
        return 0
