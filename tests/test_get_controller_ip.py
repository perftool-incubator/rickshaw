#!/usr/bin/env python3
# -*- mode: python; indent-tabs-mode: nil; python-indent-level: 4 -*-
# vim: autoindent tabstop=4 shiftwidth=4 expandtab softtabstop=4 filetype=python

"""get_controller_ip must compare configured addresses exactly.

A substring search of `ip addr` output also matches other addresses whose
text merely starts with the remote's IP (observed live: a controller with
"inet 10.6.131.7/26 brd 10.6.131.63" was reported as the controller for
remote 10.6.131.6, because 10.6.131.6 is a prefix of the broadcast address
10.6.131.63 -- every engine then fetched its config from the remote itself
and the run failed at engine-init).
"""

from tests.test_endpoints_do_roadblock import FakeRunResult, import_endpoints


IP_ADDR_OUTPUT = """\
1: lo: <LOOPBACK,UP,LOWER_UP> mtu 65536
    inet 127.0.0.1/8 scope host lo
2: eno1: <BROADCAST,MULTICAST,UP,LOWER_UP> mtu 1500
    link/ether 00:11:22:33:44:55 brd ff:ff:ff:ff:ff:ff
    inet 10.6.131.7/26 brd 10.6.131.63 scope global dynamic noprefixroute eno1
    inet 172.16.131.7/16 brd 172.16.255.255 scope global noprefixroute eno1
"""

ROUTE_GET_OUTPUT = "10.6.131.6 dev eno1 src 10.6.131.7 \n"


def _load_module():
    mod = import_endpoints()

    def fake_run_local(command, **_kwargs):
        if command == "ip addr":
            return FakeRunResult(exited=0, stdout=IP_ADDR_OUTPUT)
        if command.startswith("ip route get"):
            return FakeRunResult(exited=0, stdout=ROUTE_GET_OUTPUT)
        raise AssertionError("unexpected command: %s" % command)


    mod.run_local = fake_run_local
    return mod


def test_controller_ip_matches_remote_prefix_of_broadcast():
    """10.6.131.6 is a prefix of the broadcast 10.6.131.63 but is NOT the
    controller's address -- the controller IP must come from ip route get."""
    mod = _load_module()
    assert mod.get_controller_ip("10.6.131.6") == "10.6.131.7"


def test_controller_ip_returns_own_address_on_exact_match():
    mod = _load_module()
    assert mod.get_controller_ip("10.6.131.7") == "10.6.131.7"


def test_controller_ip_uses_route_for_other_remote():
    mod = _load_module()
    assert mod.get_controller_ip("10.6.131.8") == "10.6.131.7"
