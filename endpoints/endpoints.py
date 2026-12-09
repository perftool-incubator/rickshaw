"""
Module with common code for use by all endpoints written in Python
"""

import argparse
import base64
import calendar
from contextlib import nullcontext
import fcntl
from fabric import Connection
_FabricConnectionType = Connection
from invoke import run
import hashlib
import json
import logging
import os
from paramiko import ssh_exception
from pathlib import Path
import re
import sys
import tempfile
import time
import ipaddress
import threading
sys.path.append(str(Path(__file__).resolve().parent))
from ssh_identity import profile_socket

TOOLBOX_HOME = os.environ.get('TOOLBOX_HOME')
if TOOLBOX_HOME is None:
    print("This script requires libraries that are provided by the toolbox project.")
    print("Toolbox can be acquired from https://github.com/perftool-incubator/toolbox and")
    print("then use 'export TOOLBOX_HOME=/path/to/toolbox' so that it can be located.")
    exit(1)
else:
    p = Path(TOOLBOX_HOME) / 'python'
    if not p.exists() or not p.is_dir():
        print("ERROR: <TOOLBOX_HOME>/python ('%s') does not exist!" % (p))
        exit(2)
    sys.path.append(str(p))
from toolbox.json import *
from toolbox.messages import (
    create_roadblock_msg as _tb_create_roadblock_msg,
    prepare_user_msgs_file as _tb_prepare_user_msgs_file,
    evaluate_roadblock_result as _tb_evaluate_roadblock_result,
    save_received_messages as _tb_save_received_messages,
    ROADBLOCK_EXITS,
)
from toolbox.roadblock import do_roadblock as _tb_do_roadblock

ROADBLOCK_HOME = os.environ.get('ROADBLOCK_HOME')
if ROADBLOCK_HOME is None:
    print("This script requires libraries that are provided by the roadblock project.")
    print("Roadblock can be acquired from https://github.com/perftool-incubator/roadblock and")
    print("then use 'export ROADBLOCK_HOME=/path/to/roadblock so that it can be located.")
    exit(1)
else:
    p = Path(ROADBLOCK_HOME) / 'roadblock.py'
    if not p.exists() or not p.is_file():
        print("ERROR: <ROADBLOCK_HOME>/roadblock.py ('%s') does not exist!" % (p))
        exit(2)
    sys.path.append(str(Path(ROADBLOCK_HOME)))
from roadblock import VERBOSE_DEBUG_LEVEL

roadblock_exits = ROADBLOCK_EXITS

logger = logging.getLogger(__file__)
_ssh_connection_lock = threading.RLock()

def log_result(result, level = None):
    """
    Create a log entry with a common format for Fabric/Invoke run results

    Args:
        result (Fabric/Invoke result): The result to create a log entry for
        level(str): Optional string specifically stating how to classify the log entry rather than using the result's exit status
                    Choices: info | error | debug

    Globals:
        logger: a logger instance

    Returns:
        the return value from the resulting log function call
    """
    msg = "command '%s' exited with rc=%d:\nstdout=[\n%s]\nstderr=[\n%s]" % (result.command, result.exited, result.stdout, result.stderr)
    if (level is None and result.exited == 0) or level == "info":
        return logger.info(msg, stacklevel = 2)
    elif (level is None and result.exited != 0) or level == "error":
        return logger.error(msg, stacklevel = 2)
    elif level == "debug":
        return logger.debug(msg, stacklevel = 2)
    else:
        logger.error("Unknown level '%s' specified" % (level))
        return logger.error(msg, stacklevel = 2)

def run_remote(connection, command, validate = False, debug = False, stdin = None, env = None):
    """
    Run a command on a remote server using an existing Fabric connection

    Args:
        connection (Fabric Connection): The connection to use to run the command remotely
        command (str): The command to run
        validate (bool): Is the function being called from validation mode (which means that logging cannot be used)
        debug (bool): Is debug output enabled during validation mode
        stdin (str): A string to supply as STDIN to the command being run
        env (dict): A dictionary of environment variables to supply to the remote command being executed

    Globals:
        logger: a logger instance

    Returns:
        Fabric run result (obj)
    """
    debug_msg = "on remote '%s' as '%s' running command '%s' with input '%s' and environment variables '%s'" % (connection.host, connection.user, command, stdin, env)
    if validate:
        if debug:
            validate_debug(debug_msg)
    else:
        logger.debug(debug_msg, stacklevel = 2)

    input_stream = None
    if stdin is not None:
        result = connection.run("mktemp", hide = True, env = env)
        remote_temp_filename = None
        if result.exited == 0:
            remote_temp_filename = result.stdout.strip()

            msg = "Obtained remote temporary filename: %s" % (remote_temp_filename)
            if validate:
                validate_debug(msg)
            else:
                logger.debug(msg)
        else:
            log_result(result)
            msg = "Failed to create remote temporary file"
            if validate:
                validate_error(msg)
            else:
                logger.error(msg)
            return None

        local_temp_filename = None
        with tempfile.NamedTemporaryFile(mode = "w+t", delete = False) as nft:
            nft.write(stdin)
            local_temp_filename = nft.name
        if local_temp_filename is None:
            msg = "Failed to create local temporary file"
            if validate:
                validate_error(msg)
            else:
                logger.error(msg)
            return None
        else:
            msg = "Created local temoorary file: %s" % (local_temp_filename)
            if validate:
                validate_debug(msg)
            else:
                logger.debug(msg)

        result = connection.put(local_temp_filename, remote_temp_filename)

        command = "cat %s | %s" % (remote_temp_filename, command)

        msg = "Modified command: %s" % (command)
        if validate:
            validate_debug(msg)
        else:
            logger.debug(msg)

        real_result = connection.run(command, hide = True, warn = True, env = env)

        msg = "Removing local temporary file: %s" % (local_temp_filename)
        if validate:
            validate_debug(msg)
        else:
            logger.debug(msg)
        os.remove(local_temp_filename)

        # remove remote temp file
        msg = "Removing remote temporary file: %s" % (remote_temp_filename)
        if validate:
            validate_debug(msg)
        else:
            logger.debug(msg)
        result = connection.run("rm -v %s" % (remote_temp_filename), hide = True, env = env)
        if result.exited != 0:
            log_result(result)
            msg = "Failed to remove remote temporary file: %s" % (remote_temp_filename)
            if validate:
                validate_error(msg)
            else:
                logger.error(msg)

        return real_result
    else:
        return connection.run(command, hide = True, warn = True, env = env)

def run_local(command, validate = False, debug = False, env = None):
    """
    Run a command on the local machine using Invoke

    Args:
        command (str): The command to run on the local system
        validate (bool): Is the function being called from validation mode (which means that logging cannot be used)
        debug (bool): Is debug output enabled during validation mode
        env (dict): A dictionary of environment variables to supply to the remote command being executed

    Globals:
        logger: a logger instance

    Returns:
        an Invoke run result
    """
    debug_msg = "running local command '%s' with environment variables '%s'" % (command, env)
    if validate:
        if debug:
            validate_debug(debug_msg)
    else:
        logger.debug(debug_msg, stacklevel = 2)

    return run(command, hide = True, warn = True, env = env)

def get_result_log_level(result):
    """
    Determine the log level to return based on the provided result's return code.

    Args:
        result (Fabric/Invoke result): From a Fabric/Invoke run command

    Globals:
        None

    Returns:
        str: The appropriate log level to use to describe the result
    """
    if result.exited != 0:
        return "error"
    else:
        return "info"

def _fabric_connection_chain(connection, profile_selected=False):
    """Return Fabric connections in the gateway chain, failing closed for ProxyCommand profiles."""
    route = []
    pending = [connection]
    seen = set()
    while pending:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        route.append(current)
        # Keep the imported class separate from the constructor symbol so
        # callers and tests can replace Connection without breaking isinstance.
        # Read from __dict__ to avoid treating an unconfigured MagicMock
        # attribute as a real gateway connection.
        gateway = getattr(current, "__dict__", {}).get("gateway")
        if isinstance(gateway, _FabricConnectionType):
            pending.append(gateway)
        elif isinstance(gateway, str) and profile_selected:
            raise RuntimeError(
                "SSH identity profiles cannot use ProxyCommand gateways; use ProxyJump or a direct connection"
            )
    return route

def _fabric_host_key_name(connection):
    if connection.port == 22:
        return connection.host
    return "[{}]:{}".format(connection.host, connection.port)

class _HostKeyAliasPolicy:
    """Delegate unknown-key handling while saving accepted keys under HostKeyAlias."""

    def __init__(self, policy, alias):
        self.policy = policy
        self.alias = alias

    def missing_host_key(self, client, hostname, key):
        return self.policy.missing_host_key(client, self.alias, key)

def _load_fabric_managed_host_keys(connection, known_hosts_path):
    """Load managed pins, translating HostKeyAlias to Paramiko's lookup name."""
    client = connection.client
    host_keys = client.get_host_keys()
    host_keys.clear()
    client.load_host_keys(str(known_hosts_path))

    ssh_config = getattr(connection, "__dict__", {}).get("ssh_config", {})
    alias = ssh_config.get("hostkeyalias")
    if not alias:
        return

    alias_keys = host_keys.lookup(alias)
    pinned_keys = list(alias_keys.items()) if alias_keys is not None else []
    host_keys.clear()
    verification_name = _fabric_host_key_name(connection)
    for key_type, key in pinned_keys:
        host_keys.add(verification_name, key_type, key)

    # Paramiko's AutoAddPolicy receives the resolved host name. Save any
    # first-use key under the configured alias, matching OpenSSH semantics.
    policy = client._policy
    if isinstance(policy, _HostKeyAliasPolicy):
        policy = policy.policy
    client.set_missing_host_key_policy(_HostKeyAliasPolicy(policy, alias))

def remote_connection(host, user, validate = False, ssh_identity_profile = None):
    """
    Create a Fabric connection and open it

    Args:
       host (str): The IP address or hostname to connect to using Fabric
       user (str): The username to connect as
       validate (bool): Is the function being called from validation mode (which means that logging cannot be used)

    Globals:
        logger: a logger instance

    Returns:
       an open Fabric Connection
    """
    selected_profile = (
        ssh_identity_profile
        or os.environ.get("CRUCIBLE_SSH_IDENTITY_PROFILE")
        or None
    )
    connection = Connection(host=host, user=user)
    connection_route = _fabric_connection_chain(
        connection, profile_selected=bool(selected_profile)
    )
    if selected_profile:
        # An explicit profile is agent-only: ssh_config IdentityFile entries
        # and Paramiko's default key search must not silently add identities.
        # Fabric creates separate Connection objects for ProxyJump hops, so
        # apply the same restrictions to every connection in the route.
        for route_connection in connection_route:
            for key in (
                "key_filename",
                "look_for_keys",
                "password",
                "passphrase",
                "pkey",
                "auth_strategy",
                "gss_auth",
                "gss_kex",
                "gss_deleg_creds",
                "gss_host",
                "gss_trust_dns",
            ):
                route_connection.connect_kwargs.pop(key, None)
            route_connection.connect_kwargs["allow_agent"] = True
            route_connection.connect_kwargs["look_for_keys"] = False
            route_connection.connect_kwargs["gss_auth"] = False
            route_connection.connect_kwargs["gss_kex"] = False
            route_connection.connect_kwargs["gss_deleg_creds"] = False
            route_connection.forward_agent = False
            # Fabric's configured strategy can independently load SSH-config
            # and default keys, so profile connections use Paramiko's agent-only
            # authentication path instead.
            route_connection.config.authentication.strategy_class = None
            route_connection.config.authentication.identities = []
    selected_agent_socket = profile_socket(selected_profile)
    known_hosts_file = os.environ.get("CRUCIBLE_SSH_KNOWN_HOSTS_FILE")
    known_hosts_path = None
    if known_hosts_file:
        known_hosts_path = Path(known_hosts_file)
        known_hosts_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        flags = os.O_CREAT | os.O_RDWR
        if hasattr(os, "O_NOFOLLOW"):
            flags |= os.O_NOFOLLOW
        known_hosts_fd = os.open(known_hosts_path, flags, 0o600)
        try:
            if not os.path.isfile(known_hosts_path):
                raise RuntimeError("managed SSH known-hosts path is not a regular file")
            os.fchmod(known_hosts_fd, 0o600)
        finally:
            os.close(known_hosts_fd)
        os.chmod(known_hosts_path, 0o600)
        # Fabric's AutoAddPolicy persists newly accepted keys to the file
        # loaded here; existing mismatched keys remain a hard failure. Load
        # the same managed trust store for every ProxyJump connection too.
        for route_connection in connection_route:
            _load_fabric_managed_host_keys(route_connection, known_hosts_path)
    attempts = 5
    attempt = 0
    while attempt < attempts:
        try:
            attempt += 1
            # Paramiko reads SSH_AUTH_SOCK while authenticating. Its API does
            # not accept an Agent object, so serialize only the short open
            # operation while selecting a per-remote filtered socket.
            # Profile selection temporarily changes process-wide
            # SSH_AUTH_SOCK. Ambient connections in the same mixed-profile
            # endpoint must take the same lock or they can borrow that key.
            profile_auth_active = (
                os.environ.get("CRUCIBLE_SSH_PROFILE_ACTIVE") == "1"
            )
            connection_lock = (
                _ssh_connection_lock
                if selected_agent_socket is not None or profile_auth_active
                else nullcontext()
            )
            with connection_lock:
                previous_agent_socket = os.environ.get("SSH_AUTH_SOCK")
                lock_fd = None
                try:
                    if selected_agent_socket:
                        os.environ["SSH_AUTH_SOCK"] = selected_agent_socket
                    unknown_route_host = known_hosts_path is not None and any(
                        route_connection.client.get_host_keys().lookup(
                            _fabric_host_key_name(route_connection)
                        ) is None
                        for route_connection in connection_route
                    )
                    if unknown_route_host:
                        lock_path = known_hosts_path.with_name(known_hosts_path.name + ".lock")
                        lock_fd = os.open(lock_path, flags, 0o600)
                        fcntl.flock(lock_fd, fcntl.LOCK_EX)
                        # Another endpoint process may have accepted a first-use
                        # key while this route was waiting for the lock.
                        for route_connection in connection_route:
                            _load_fabric_managed_host_keys(
                                route_connection, known_hosts_path
                            )
                    connection.open()
                finally:
                    if lock_fd is not None:
                        fcntl.flock(lock_fd, fcntl.LOCK_UN)
                        os.close(lock_fd)
                    if selected_agent_socket:
                        if previous_agent_socket is None:
                            os.environ.pop("SSH_AUTH_SOCK", None)
                        else:
                            os.environ["SSH_AUTH_SOCK"] = previous_agent_socket
            if attempt > 1:
                msg = "Connected to remote '%s' as user '%s' after %d attempts" % (host, user, attempt)
                if validate:
                    validate_comment(msg)
                else:
                    logger.info(msg)
            break
        except (ssh_exception.AuthenticationException, ssh_exception.NoValidConnectionsError) as e:
            msg = "Failed to connect to remote '%s' as user '%s' on attempt %d due to '%s'" % (host, user, attempt, str(e))
            if validate:
                validate_comment(msg)
            else:
                logger.warning(msg)

            if attempt == attempts:
                msg = "Failed to connect to remote '%s' as user '%s' and maximum number of attempts (%d) has been exceeded.  Reraising exception '%s'" % (host, user, attempts, str(e))
                if validate:
                    validate_error(msg)
                else:
                    logger.error(msg)
                raise e
            else:
                time.sleep(1)
    return connection

def validate_log(msg):
    """
    Log a validation message

    Args:
        msg (str): The message to log

    Globals:
        None

    Returns:
        None
    """
    return print(msg)

def validate_comment(msg):
    """
    Log a validation comment message

    Args:
        msg (str): The message to log

    Globals:
        None

    Returns:
        None
    """
    return print("#" + msg)

def validate_error(msg):
    """
    Log a validation error message

    Args:
        msg (str): The message to log

    Globals:
        None

    Returns:
        None
    """
    return print("ERROR: " + msg)

def validate_warning(msg):
    """
    Log a validation warning message

    Args:
        msg (str): The message to log

    Globals:
        None

    Returns:
        None
    """
    return print("# WARNING: " + msg)

def validate_debug(msg):
    """
    Log a vlidation debug message

    Args:
        msg (str): The message to log

    Globals:
        None

    Returns:
        None
    """
    return print("# DEBUG: " + msg)

def log_cli(args):
    """
    Log the script invocation details in a readable form

    Args:
        args (namespace): the script's CLI parameters

    Globals:
        logger: a logger instance

    Returns:
        0
    """
    logger.info("Logging CLI")

    logger.info("CLI parameters:\n%s" % (cli_stream()))

    the_args = dict()
    for arg in args.__dict__:
        the_args[str(arg)] = args.__dict__[arg]
    logger.info("argparse:\n %s" % (dump_json(the_args)))

    return 0

def log_env():
    """
    Log the environment variables in a readable form

    Args:
        None

    Globals:
        logger: a logger instance

    Returns:
        0
    """
    environment = dict(os.environ)
    if "SSH_AUTH_SOCK" in environment:
        environment["SSH_AUTH_SOCK"] = "<redacted>"
    logger.info("Logging Environment Variables:\n%s" % (dump_json(environment)))

    return 0

def cli_stream():
    """
    Recreate the argument list that the script was called with

    Args:
        None

    Globals:
        sys.argv (list): The user provided CLI arguments

    Returns:
        stream (str): A formatted string of the user provided CLI arguments
    """
    stream = ""
    for i in range(1, len(sys.argv)):
        stream += " %s" % sys.argv[i]
    return stream

def not_json_serializable(obj):
    """
    Convert non-serializable variables into something that can be handled by the JSON conversion process'

    Args:
        obj: a non-serializable variable

    Globals:
        None

    Returns:
        str: a representation of the object that can be serialized into a json property value
    """
    try:
        return obj.to_dictionary()
    except AttributeError:
        return repr(obj)

def dump_json(obj):
    """
    Convert a variable into a formatted JSON string

    Args:
        obj: A variable of potentially many types to convert into a JSON string

    Globals:
        None

    Returns:
        str: A formatted string containing the JSON representation of obj
    """
    return json.dumps(obj, indent = 4, separators=(',', ': '), sort_keys = True, default = not_json_serializable)

def expand_id_range(id_range):
    """
    Helper function to expand an ID range

    Args:
        id_range (str): An ID range in one of the following forms [ "A-E", "F" ]

    Globals:
        None

    Returns:
        expanded_ids (list): A list containing the broken out IDs in integer format such as [ A, B, C, D, E ] or [ F ]
    """
    expanded_ids = []

    split_id_range = id_range.split("-")
    if len(split_id_range) == 1:
        expanded_ids.append(int(split_id_range[0]))
    else:
        split_id_range = list(map(int, split_id_range))
        if split_id_range[0] >= 0 and split_id_range[0] < split_id_range[1]:
            for subid in range(split_id_range[0], split_id_range[1]+1):
                expanded_ids.append(subid)
        else:
            raise ValueError("Invalid id range: %s" % (id_range))

    return expanded_ids

def expand_ids(ids):
    """
    Take a IDs specification and expand it

    Args:
        ids (str, int, or list): A complex variable containing one of many forms of ID representation
                                 such as [ "A-E", "A-E+H-K+M", "A", A, [ A, "C-E", "H" ] ]

    Globals:
        None

    Returns:
        new_ids (list): A list containing the broken out IDs in integer format such as [ A, B, C, D, E] or
                        [ A, B, C, D, E, H, J, K, M ] or [ A ] or [ A ] or [ A, C, D, E, H ]
    """
    new_ids = []

    if isinstance(ids, str):
        subids = ids.split("+")
        for subid in subids:
            new_ids.extend(expand_id_range(subid))
    elif isinstance(ids, int):
        new_ids.append(ids)
    elif isinstance(ids, list):
        for id in ids:
            if isinstance(id, int):
                new_ids.append(id)
            elif isinstance(id, str):
                new_ids.extend(expand_id_range(id))

    new_ids.sort()

    return new_ids

def is_ip(ip_address):
    """
    Determine if the provided variable contains an IPv4 of IPv6 address

    Args:
        ip_address (str): A string to check if it is a valid IPv4 or IPv5 address (it could be a hostname)

    Globals:
        logger: a logger instance

    Returns:
        True or False
    """
    logger.info("Checking to see if '%s' is an IP address" % (ip_address))
    try:
        ipaddress.ip_address(ip_address)
        return True
    except ValueError:
        return False

def get_controller_ip(host):
    """
    Determine the correct controller IP address for the provided host to contact the controller at

    Args:
        host (str): Either a hostname or an IP address for a remote

    Globals:
        None

    Returns:
        controller_ip (str): The controller's IP address that the specified remote can use to contact it
    """
    controller_ip = None

    if host == "localhost":
        cmd = "ip addr show lo"
        result = run_local(cmd)
        if result.exited != 0:
            raise ValueError("Failed to successfully run '%s'" % (cmd))
        for line in result.stdout.splitlines():
            # looking for something like the following line
            #    inet 127.0.0.1/8 scope host lo
            m = re.search(r"inet\s+(\d+\.\d+\.\d+\.\d+)", line)
            if m:
                controller_ip = m.group(1)
                break
        if controller_ip is None or not is_ip(controller_ip):
            raise ValueError("Failed to map localhost to loopback IP address (got '%s')" % controller_ip)
        else:
            host = controller_ip
            controller_ip = None

    remote_ip = None
    if is_ip(host):
        cmd = "ip addr"
        result = run_local(cmd)
        if result.exited != 0:
            raise ValueError("Failed to successfully run '%s'" % (cmd))
        for line in result.stdout.splitlines():
            # Extract the configured address and compare it exactly: a
            # substring search also matches other addresses whose text
            # starts with this IP.  Observed live: a controller with
            # "inet 10.6.131.7/26 brd 10.6.131.63 ..." matched the remote
            # 10.6.131.6 (a prefix of the broadcast address 10.6.131.63),
            # so rickshaw told the engine the controller was the remote
            # itself, and every run failed at engine-init.
            m = re.search(r"inet\s+(\d+\.\d+\.\d+\.\d+)", line)
            if m and m.group(1) == host:
                # the provided ip address is mine so it is the one to use
                return host
        # the provided ip address is not mine -- so it is the remotes's
        remote_ip = host
    else:
        cmd = "host %s" % (host)
        result = run_local(cmd)
        if result.exited != 0:
            raise ValueError("Failed to successfully run '%s'" % (cmd))
        for line in result.stdout.splitlines():
            m = re.search(r"has address", line)
            if m:
                split_line = line.split("has address ")
                if len(split_line) > 1:
                    remote_ip = split_line[1]
                    break
        if remote_ip is None or not is_ip(remote_ip):
            raise ValueError("Failed to determine remote IP address (got '%s')" % (remote_ip))

    # now that we have the remote's ip address, figure out what
    # controller ip this remote will need to use to contact the
    # controller
    cmd = "ip route get %s" % (remote_ip)
    result = run_local(cmd)
    if result.exited != 0:
        raise ValueError("Failed to successfully run '%s'" % (cmd))
    for line in result.stdout.splitlines():
        m = re.search(r"src ", line)
        if m:
            split_line = line.split("src ")
            if len(split_line) > 1:
                split_line = split_line[1].split(" ")
                if len(split_line) > 1:
                    controller_ip = split_line[0]
                    break
    if controller_ip is None or not is_ip(controller_ip):
        raise ValueError("Failed to determine controller IP address (got '%s')" % (controller_ip))

    return controller_ip

def create_roadblock_msg(recipient_type, recipient_id, payload_type, payload):
    """Create a user built roadblock message.

    Delegates to toolbox.messages.create_roadblock_msg().
    """
    return _tb_create_roadblock_msg(recipient_type, recipient_id, payload_type, payload)

def do_roadblock(roadblock_id = None, label = None, timeout = None, messages = None, wait_for = None, abort = None, follower_id = None, redis_password = None, msgs_dir = None, connection_watchdog = None):
    """
    Run a roadblock

    Thin endpoint-specific wrapper around toolbox.roadblock.do_roadblock():
    adds the pre-connect ping diagnostic and message stream logging that
    callers of this function rely on, then delegates the actual roadblock
    mechanics to the shared implementation also used by engine_lib.py.

    Args:
        roadblock_id (str): The base ID to use as part of the roadblock's name
        label (str): The name of the roadblock to participate in
        timeout (int): An optional timeout value to use for the roadblock
        messages (str): An optional messages file to send
        wait_for (str): An optional command to wait on to complete the roadblock
        abort (bool): An optional parameter specifying that a abort should be sent
        follower_id (str): The follower ID to use to communicate with the leader
        redis_password (str): The password used to connect to the redis server
        msgs_dir (str): The directory where the message log should be saved
        connection_watchdog (bool): Should the connection watchdog be enabled

    Globals:
        logger: a logger instance

    Returns:
        rc (int): The return code for the roadblock
    """
    if label is None:
        logger.error("No roadblock label specified", stacklevel = 2)
        raise ValueError("No roadblock label specified")

    logger.info("Processing roadblock '%s'" % (label), stacklevel = 2)

    if timeout is None:
        timeout = 300
        logger.info("[%s] No roadblock timeout specified, defaulting to %d" % (label, timeout))
    else:
        logger.info("[%s] Roadblock timeout set to %d" % (label, timeout))

    msgs_log_file = msgs_dir + "/" + label + ".json"
    logger.info("[%s] Logging messages to: %s" % (label, msgs_log_file))

    redis_server = "localhost"

    result = run_local("ping -w 10 -c 4 " + redis_server)
    ping_log_msg = "[%s] Pinged redis server '%s' with return code %d:\nstdout:\n%sstderr:\n%s" % (label, redis_server, result.exited, result.stdout, result.stderr)
    if result.exited != 0:
        logger.error(ping_log_msg)
    else:
        logger.info(ping_log_msg)

    rc, _ = _tb_do_roadblock(roadblock_id = roadblock_id,
                             label = label,
                             role = "follower",
                             follower_id = follower_id,
                             leader_id = "controller",
                             timeout = timeout,
                             redis_server = redis_server,
                             redis_password = redis_password,
                             messages = messages,
                             abort = abort,
                             connection_watchdog = connection_watchdog,
                             msgs_dir = msgs_dir,
                             wait_for = wait_for)
    result_log_msg = "[%s] Roadblock resulted in return code %d" % (label, rc)
    if rc != 0:
        logger.error(result_log_msg)
    else:
        logger.info(result_log_msg)

    if os.path.exists(msgs_log_file):
        stream = ""
        with open(msgs_log_file, "r", encoding = "ascii") as msgs_log_file_fp:
            for line in msgs_log_file_fp:
                stream += line
        logger.info("[%s] Logged messages from roadblock:\n%s" % (label, stream))

    logger.info("[%s] Returning %d" % (label, rc))
    return rc

def prepare_roadblock_user_msgs_file(iteration_sample_dir, engine_tx_msgs_dir, roadblock_name):
    """Prepare queued messages for distribution via roadblock.

    Delegates to toolbox.messages.prepare_user_msgs_file().
    """
    return _tb_prepare_user_msgs_file(engine_tx_msgs_dir, iteration_sample_dir, roadblock_name)

def evaluate_roadblock(quit, abort, roadblock_name, roadblock_rc, iteration_sample, engine_rx_msgs_dir, max_sample_failures):
    """Evaluate roadblock status and its effect on the test.

    Delegates core evaluation to toolbox.messages.evaluate_roadblock_result()
    and applies state mutations to iteration_sample.
    """
    result = _tb_evaluate_roadblock_result(roadblock_rc, roadblock_name, engine_rx_msgs_dir)

    if result["is_timeout"]:
        quit = True

    if result["is_abort"] and not abort:
        iteration_sample["attempt-fail"] = 1
        iteration_sample["failures"] += 1
        logger.info("iteration sample failures is now %d", iteration_sample["failures"])

        if iteration_sample["failures"] >= max_sample_failures:
            iteration_sample["complete"] = True
            logger.error(
                "A maximum of %d failures for iteration %d has been reached",
                iteration_sample["failures"], iteration_sample["iteration-id"],
            )

        abort = True

    if result["messages"]:
        split_roadblock_name = roadblock_name.split(":")
        roadblock_label = split_roadblock_name[1]
        _tb_save_received_messages(result["messages"], engine_rx_msgs_dir, roadblock_label)

    return quit, abort

def my_make_dirs(mydir):
    """
    Created the requested directory (recursively if necessary)

    Args:
        mydir (str): The directory that needs to be created

    Globals:
        logger: a logger instance

    Returns:
        None
    """
    logger.info("Creating directory %s (recursively if necessary)" % (mydir), stacklevel = 2)
    return os.makedirs(mydir, exist_ok = True)

def build_benchmark_engine_mapping(benchmarks):
    """
    Build the benchmark-to-engine mapping

    Args:
        benchmarks (list): The list of benchmarks from the run-file

    Globals:
        None

    Returns:
        mapping (dict): A collection of dictionaries which maps particular client/server IDs to a particular benchmark
    """
    mapping = dict()

    for benchmark_idx,benchmark in enumerate(benchmarks):
        benchmark_id = benchmark["name"] + "-" + str(benchmark_idx)
        mapping[benchmark_id] = {
            "name": benchmark["name"],
            "ids": expand_ids(benchmark["ids"])
        }

    return mapping

def benchmark_topology_for_engine(settings, role, engine_name):
    """Return optional topology metadata for an engine such as ``server-2``."""
    try:
        engine_id = int(engine_name.rsplit("-", 1)[1])
    except (AttributeError, IndexError, ValueError):
        return None

    topology_by_benchmark = settings.get("engines", {}).get("topology", {})
    for topology in topology_by_benchmark.values():
        if engine_id in topology.get(role + "-ids", []):
            return topology

    return None

def gmtimestamp_to_gmepoch(gmtimestamp):
    """
    Convert the provided formatted UTC timestamp to a UTC epoch timestamp

    Args:
        gmtimestamp (str): A formatted UTC tiemstamp such as "2024-04-11 14:30:39 +0000 UTC"

    Globals:
        None

    Returns:
        gmepoch (int): A UTC epoch timestamp such as 1712949457
    """
    gmepoch = None

    time_struct = time.strptime(gmtimestamp, "%Y-%m-%d %H:%M:%S %z %Z")

    gmepoch = calendar.timegm(time_struct)

    return gmepoch

def image_created_expiration_gmepoch(value, unit):
    """
    Determine the UTC epoch timetamp that any image created before is expired

    Args:
        value (int): The number of units to consider as teh expiration time post creation
        unit (str): The unit of the value -- either "days" or "weeks"

    Globals:
        None

    Returns:
        gmepoch (int): A UTC epoch timestamp such as 1712949457 from <value> <units> ago.  Any image with a creation
                       date older than this is expired
    """
    if unit == "weeks":
        #       seconds/min  minutes/hour  hours/day  days/week  weeks
        delta = 60           * 60          * 24       * 7        * value
    elif unit == "days":
        #       seconds/min  minutes/jour  hours/day  days
        delta = 60           * 60          * 24       * value

    gmepoch = calendar.timegm(time.gmtime()) - delta

    return gmepoch

def image_expiration_gmepoch():
    """
    Return the UTC epoch timestamp that any image expiring before is expired

    Args:
        None

    Globals:
        None


    Returns:
        gmepoch (int): The current UTC epoch timestamp such as 1712949457.  Any image with an
                       expiration date older than this is expired
    """
    gmepoch = calendar.timegm(time.gmtime())

    return gmepoch

def setup_logger(log_level):
    """
    Setup the logging infrastructure that is used for everything except validation

    Args:
        log_level (str): the logging level to use

    Globals:
        None

    Returns:
        a logging instance
    """
    log_format = logging.Formatter('[LOG %(asctime)s %(levelname)s %(module)s %(funcName)s:%(lineno)d][Thread %(threadName)s] %(message)s')

    logging_handler = logging.StreamHandler(sys.stdout)
    logging_handler.setFormatter(log_format)

    match log_level:
        case "debug" | "verbose":
            logging_handler.setLevel(logging.DEBUG)
        case "verbose-debug":
            logging_handler.setLevel(VERBOSE_DEBUG_LEVEL)
        case "normal" | _:
            logging_handler.setLevel(logging.INFO)

    root_logger = logging.getLogger()
    root_logger.setLevel(VERBOSE_DEBUG_LEVEL)
    root_logger.addHandler(logging_handler)

    # change the main thread's name so it fits with other usage in the endpoints
    main_thread = threading.main_thread()
    main_thread.name = "Main"

    return logging.getLogger(__file__)

def process_pre_deploy_roadblock(roadblock_id = None, endpoint_label = None, roadblock_password = None, deployment_followers = None, roadblock_messages_dir = None, roadblock_timeouts = None, early_abort = None, roadblock_connection_watchdog = None):
    """
    Process the beginning and ending roadblocks associated with synchronizing a test

    Args:
        roadblock_id (str): The base ID to use as part of a roadblock's name
        endpoint_label (str): The name of the calling endpoint
        roadblock_password (str): The password that roadblock uses to connect to it's server
        deployment_followers (list): A list of the deploynment followers to inform the roadblock leader about
        roadblock_messages_dir (str): The directory where roadblock messages should be stored
        roadblock_timeouts (dict): The roadblock timeout values from rickshaw-settings
        early_abort (bool): Abort the run as early as possible due to an error early in initialization
        roadblock_connection_watchdog (bool): Should the connection watchdog be enabled

    Globals:
        logger: a logger instance

    Returns:
        status (int): 0 for success, != 0 for failure
    """
    logger.info("Starting to process pre-deploy roadblock")

    deployment_followers_msg_file = None
    if deployment_followers is not None:
        logger.info("A deployment followers list was provided")
        
        if len(deployment_followers) > 0:
            logger.info("Informing roadblock leader of these deployment followers: %s" % (deployment_followers))

            deployment_followers_msg_payload = {
                "deployment-followers": deployment_followers
            }
            deployment_followers_msg = create_roadblock_msg("all", "all", "user-object", deployment_followers_msg_payload)

            deployment_followers_msg_file = roadblock_messages_dir + "/deployment-followers.json"
            logger.info("Writing deployment followers message to %s" % (deployment_followers_msg_file))
            with open(deployment_followers_msg_file, "w", encoding = "ascii") as deployment_followers_msg_file_fp:
                deployment_followers_msg_file_fp.write(dump_json(deployment_followers_msg))
        else:
            logger.info("No deplyment followers to inform the roadblock leader about")
    else:
        logger.info("The deployment followers list was not provided")

    rc = do_roadblock(roadblock_id = roadblock_id,
                      follower_id = endpoint_label,
                      label = "endpoint-pre-deploy-begin",
                      timeout = roadblock_timeouts["default"],
                      messages = deployment_followers_msg_file,
                      redis_password = roadblock_password,
                      msgs_dir = roadblock_messages_dir,
                      abort = early_abort,
                      connection_watchdog = roadblock_connection_watchdog)
    if rc != 0:
        return rc

    rc = do_roadblock(roadblock_id = roadblock_id,
                      follower_id = endpoint_label,
                      label = "endpoint-pre-deploy-end",
                      timeout = roadblock_timeouts["default"],
                      redis_password = roadblock_password,
                      msgs_dir = roadblock_messages_dir,
                      connection_watchdog = roadblock_connection_watchdog)
    if rc != 0:
        return rc

    return 0

def process_roadblocks(callbacks = None, roadblock_id = None, endpoint_label = None, endpoint_deploy_timeout = None, roadblock_password = None, new_followers = None, roadblock_messages_dir = None, roadblock_timeouts = None, max_sample_failures = None, engine_commands_dir = None, endpoint_dir = None, early_abort = False, roadblock_connection_watchdog = None):
    """
    Process the beginning and ending roadblocks associated with synchronizing a test

    Args:
        callbacks (dict): A dictionary of callbacks to endpoint specific actions.  It can define:
                          engine-init
                          collect-sysinfo
                          test-start
                          test-stop
                          remote-cleanup
                          rescue-engine-logs
        roadblock_id (str): The base ID to use as part of a roadblock's name
        endpoint_label (str): The name of the calling endpoint
        endpoint_deploy_timeout (int): The computed timeout value for endpoint engine deployment
        roadblock_password (str): The password that roadblock uses to connect to it's server
        new_followers (list): A list of the new followers to inform the roadblock leader about
        roadblock_messages_dir (str): The directory where roadblock messages should be stored
        roadblock_timeouts (dict): The roadblock timeout values from rickshaw-settings
        max_sample_failures (int): The maximum number of times a sample can fail before the iteration is considered a failure
        engine_commands_dir (str): Directory where the engine commands can be found
        endpoint_dir (str): The base endpoint directory for storing endpoint specific information
        early_abort (bool): Abort the run as early as possible due to an error early in initialization
        roadblock_connection_watchdog (bool): Should the connection watchdog be enabled

    Globals:
        logger: a logger instance

    Returns:
        0
    """
    logger.info("Starting to process roadblocks")

    new_followers_msg_file = None
    if len(new_followers) > 0:
        logger.info("Informing roadblock leader of these new followers: %s" % (new_followers))

        new_followers_msg_payload = {
            "new-followers": new_followers
        }
        new_followers_msg = create_roadblock_msg("all", "all", "user-object", new_followers_msg_payload)

        new_followers_msg_file = roadblock_messages_dir + "/new-followers.json"
        logger.info("Writing new followers message to %s" % (new_followers_msg_file))
        with open(new_followers_msg_file, "w", encoding = "ascii") as new_followers_msg_file_fp:
            new_followers_msg_file_fp.write(dump_json(new_followers_msg))
    else:
        logger.info("No new followers to inform the roadblock leader about")

    # Separate flag because finally also fires on uncaught exceptions, not just rc != 0 returns
    roadblocks_completed = False

    try:
        rc = do_roadblock(roadblock_id = roadblock_id,
                          follower_id = endpoint_label,
                          label = "endpoint-deploy-begin",
                          timeout = endpoint_deploy_timeout,
                          messages = new_followers_msg_file,
                          redis_password = roadblock_password,
                          msgs_dir = roadblock_messages_dir,
                          connection_watchdog = roadblock_connection_watchdog)
        if rc != 0:
            return rc
        rc = do_roadblock(roadblock_id = roadblock_id,
                          follower_id = endpoint_label,
                          label = "endpoint-deploy-end",
                          timeout = endpoint_deploy_timeout,
                          redis_password = roadblock_password,
                          msgs_dir = roadblock_messages_dir,
                          abort = early_abort,
                          connection_watchdog = roadblock_connection_watchdog)
        if rc != 0:
            return rc

        rc = do_roadblock(roadblock_id = roadblock_id,
                          follower_id = endpoint_label,
                          label = "engine-init-begin",
                          timeout = roadblock_timeouts["engine-start"],
                          redis_password = roadblock_password,
                          msgs_dir = roadblock_messages_dir,
                          connection_watchdog = roadblock_connection_watchdog)
        if rc != 0:
            return rc
        callback = "engine-init"
        engine_init_msgs = None
        if callback in callbacks and callbacks[callback] is not None:
            logger.info("Calling endpoint specified callback for '%s'" % (callback))
            engine_init_msgs = callbacks[callback]()
        else:
            logger.info("Calling endpoint did not specify a callback for '%s'" % (callback))
        rc = do_roadblock(roadblock_id = roadblock_id,
                          follower_id = endpoint_label,
                          label = "engine-init-end",
                          timeout = roadblock_timeouts["engine-start"],
                          messages = engine_init_msgs,
                          redis_password = roadblock_password,
                          msgs_dir = roadblock_messages_dir,
                          connection_watchdog = roadblock_connection_watchdog)
        if rc != 0:
            return rc

        rc = do_roadblock(roadblock_id = roadblock_id,
                          follower_id = endpoint_label,
                          label = "get-data-begin",
                          timeout = roadblock_timeouts["default"],
                          redis_password = roadblock_password,
                          msgs_dir = roadblock_messages_dir,
                          connection_watchdog = roadblock_connection_watchdog)
        if rc != 0:
            return rc
        rc = do_roadblock(roadblock_id = roadblock_id,
                          follower_id = endpoint_label,
                          label = "get-data-end",
                          timeout = roadblock_timeouts["default"],
                          redis_password = roadblock_password,
                          msgs_dir = roadblock_messages_dir,
                          connection_watchdog = roadblock_connection_watchdog)
        if rc != 0:
            return rc

        rc = do_roadblock(roadblock_id = roadblock_id,
                          follower_id = endpoint_label,
                          label = "collect-sysinfo-begin",
                          timeout = roadblock_timeouts["collect-sysinfo"],
                          redis_password = roadblock_password,
                          msgs_dir = roadblock_messages_dir,
                          connection_watchdog = roadblock_connection_watchdog)
        if rc != 0:
            return rc
        callback = "collect-sysinfo"
        engine_init_msgs = None
        if callback in callbacks and callbacks[callback] is not None:
            logger.info("Calling endpoint specified callback for '%s'" % (callback))
            engine_init_msgs = callbacks[callback]()
        else:
            logger.info("Calling endpoint did not specify a callback for '%s'" % (callback))
        rc = do_roadblock(roadblock_id = roadblock_id,
                          follower_id = endpoint_label,
                          label = "collect-sysinfo-end",
                          timeout = roadblock_timeouts["collect-sysinfo"],
                          redis_password = roadblock_password,
                          msgs_dir = roadblock_messages_dir,
                          connection_watchdog = roadblock_connection_watchdog)
        if rc != 0:
            return rc

        rc = do_roadblock(roadblock_id = roadblock_id,
                          follower_id = endpoint_label,
                          label = "start-tools-begin",
                          timeout = roadblock_timeouts["default"],
                          redis_password = roadblock_password,
                          msgs_dir = roadblock_messages_dir,
                          connection_watchdog = roadblock_connection_watchdog)
        if rc != 0:
            return rc
        rc = do_roadblock(roadblock_id = roadblock_id,
                          follower_id = endpoint_label,
                          label = "start-tools-end",
                          timeout = roadblock_timeouts["default"],
                          redis_password = roadblock_password,
                          msgs_dir = roadblock_messages_dir,
                          connection_watchdog = roadblock_connection_watchdog)
        if rc != 0:
            return rc

        rc = process_bench_roadblocks(callbacks = callbacks,
                                      roadblock_id = roadblock_id,
                                      endpoint_label = endpoint_label,
                                      roadblock_password = roadblock_password,
                                      max_sample_failures = max_sample_failures,
                                      roadblock_messages_dir = roadblock_messages_dir,
                                      roadblock_timeouts = roadblock_timeouts,
                                      engine_commands_dir = engine_commands_dir,
                                      endpoint_dir = endpoint_dir,
                                      roadblock_connection_watchdog = roadblock_connection_watchdog)
        if rc != 0:
            return rc

        roadblocks_completed = True
    finally:
        if not roadblocks_completed:
            callback = "rescue-engine-logs"
            if callbacks is not None and callback in callbacks and callbacks[callback] is not None:
                logger.error("Rescuing engine logs due to early exit from process_roadblocks")
                try:
                    callbacks[callback]()
                except Exception as err:
                    logger.error("Engine log rescue failed during early-exit handling: %s", err)

    do_roadblock(roadblock_id = roadblock_id,
                 follower_id = endpoint_label,
                 label = "stop-tools-begin",
                 timeout = roadblock_timeouts["default"],
                 redis_password = roadblock_password,
                 msgs_dir = roadblock_messages_dir,
                 connection_watchdog = roadblock_connection_watchdog)
    do_roadblock(roadblock_id = roadblock_id,
                 follower_id = endpoint_label,
                 label = "stop-tools-end",
                 timeout = roadblock_timeouts["default"],
                 redis_password = roadblock_password,
                 msgs_dir = roadblock_messages_dir,
                 connection_watchdog = roadblock_connection_watchdog)

    do_roadblock(roadblock_id = roadblock_id,
                 follower_id = endpoint_label,
                 label = "send-data-begin",
                 timeout = roadblock_timeouts["default"],
                 redis_password = roadblock_password,
                 msgs_dir = roadblock_messages_dir,
                 connection_watchdog = roadblock_connection_watchdog)
    do_roadblock(roadblock_id = roadblock_id,
                 follower_id = endpoint_label,
                 label = "send-data-end",
                 timeout = roadblock_timeouts["default"],
                 redis_password = roadblock_password,
                 msgs_dir = roadblock_messages_dir,
                 connection_watchdog = roadblock_connection_watchdog)

    do_roadblock(roadblock_id = roadblock_id,
                 follower_id = endpoint_label,
                 label = "endpoint-cleanup-begin",
                 timeout = roadblock_timeouts["default"],
                 redis_password = roadblock_password,
                 msgs_dir = roadblock_messages_dir,
                 connection_watchdog = roadblock_connection_watchdog)
    callback = "remote-cleanup"
    engine_init_msgs = None
    if callback in callbacks and callbacks[callback] is not None:
        logger.info("Calling endpoint specified callback for '%s'" % (callback))
        engine_init_msgs = callbacks[callback]()
    else:
        logger.info("Calling endpoint did not specify a callback for '%s'" % (callback))
    do_roadblock(roadblock_id = roadblock_id,
                 follower_id = endpoint_label,
                 label = "endpoint-cleanup-end",
                 timeout = roadblock_timeouts["default"],
                 redis_password = roadblock_password,
                 msgs_dir = roadblock_messages_dir,
                 connection_watchdog = roadblock_connection_watchdog)

    return 0

def process_bench_roadblocks(callbacks = None, roadblock_id = None, endpoint_label = None, roadblock_password = None, max_sample_failures = None, roadblock_messages_dir = None, roadblock_timeouts = None, engine_commands_dir = None, endpoint_dir = None, roadblock_connection_watchdog = None):
    """
    Handle the running and evaluation of roadblocks while looping through the iterations and samples

    Args:
        callbacks (dict): A dictionary of callbacks to endpoint specific actions.  It can define:
                          engine-init
                          collect-sysinfo
                          test-start
                          test-stop
                          remote-cleanup
        roadblock_id (str): The base ID to use as part of a roadblock's name
        endpoint_label (str): The name of the calling endpoint
        roadblock_password (str): The password that roadblock uses to connect to it's server
        max_sample_failures (int): The maximum number of times a sample can fail before the iteration is considered a failure
        roadblock_messages_dir (str): The directory where roadblock messages should be stored
        roadblock_timeouts (dict): The roadblock timeout values from rickshaw-settings
        engine_commands_dir (str): Directory where the engine commands can be found
        endpoint_dir (str): The base endpoint directory for storing endpoint specific information
        roadblock_connection_watchdog (bool): Should the connection watchdog be enabled

    Globals:
        logger: a logger instance

    Returns:
        0
    """
    logger.info("Starting to process benchmark roadblocks")

    rc = do_roadblock(roadblock_id = roadblock_id,
                      follower_id = endpoint_label,
                      label = "setup-bench-begin",
                      timeout = roadblock_timeouts["default"],
                      redis_password = roadblock_password,
                      msgs_dir = roadblock_messages_dir,
                      connection_watchdog = roadblock_connection_watchdog)
    if rc != 0:
        return rc

    iteration_sample_data = []

    logger.info("Initializing data structures")
    bench_cmds, err = load_json_file(engine_commands_dir + "/client/1/start.json.xz", uselzma = True)
    if bench_cmds is None:
        logger.error("Failed to load bench commands from %s/client/1/start.json.xz: %s" % (engine_commands_dir, err))
        return 1
    for entry in bench_cmds:
        iteration_sample = entry["test"]
        split = iteration_sample.split("-")
        iteration_id = int(split[0])
        sample_id = int(split[1])

        logger.info("iteration_sample=%s iteration_id=%s sample_id=%s" % (iteration_sample, iteration_id, sample_id))

        obj = {
            "iteration-sample": iteration_sample,
            "iteration-id": iteration_id,
            "sample-id": sample_id,
            "failures": 0,
            "complete": False,
            "attempt-num": 0,
            "attempt-fail": 0
        }
        iteration_sample_data.append(obj)

    logger.info("Total tests: %d" % (len(iteration_sample_data)))

    rc = do_roadblock(roadblock_id = roadblock_id,
                      follower_id = endpoint_label,
                      label = "setup-bench-end",
                      timeout = roadblock_timeouts["default"],
                      redis_password = roadblock_password,
                      msgs_dir = roadblock_messages_dir,
                      connection_watchdog = roadblock_connection_watchdog)
    if rc != 0:
        return rc

    quit = False
    abort = False
    timeout = roadblock_timeouts["default"]
    current_test = 0

    for iteration_sample_idx,iteration_sample in enumerate(iteration_sample_data):
        if quit:
            break

        current_test += 1

        iteration_sample_dir = "%s/iteration-%d/sample-%d" % (endpoint_dir, iteration_sample["iteration-id"], iteration_sample["sample-id"])
        engine_msgs_dir = "%s/msgs" % (iteration_sample_dir)
        engine_tx_msgs_dir = "%s/tx" % (engine_msgs_dir)
        engine_rx_msgs_dir = "%s/rx" % (engine_msgs_dir)
        logger.info("Creating iteration+sample directories")
        for current_dir in [ iteration_sample_dir, engine_msgs_dir, engine_tx_msgs_dir, engine_rx_msgs_dir ]:
            my_make_dirs(current_dir)

        abort = False
        while not quit and not abort and not iteration_sample["complete"] and iteration_sample["failures"] < max_sample_failures:
            iteration_sample["attempt-fail"] = 0
            iteration_sample["attempt-num"] += 1

            logger.info("Starting iteration %d sample %d (test %d of %d) attempt number %d of %d" %
                     (
                         iteration_sample["iteration-id"],
                         iteration_sample["sample-id"],
                         current_test,
                         len(iteration_sample_data),
                         iteration_sample["attempt-num"],
                         max_sample_failures
                     ))

            rb_name = None
            test_id = "%d-%d-%d" % (iteration_sample["iteration-id"], iteration_sample["sample-id"], iteration_sample["attempt-num"])
            rb_prefix = "%s:" % (test_id)

            ####################################################################
            rb_name = "%s%s" % (rb_prefix, "infra-start-begin")
            user_msgs_file = prepare_roadblock_user_msgs_file(iteration_sample_dir, engine_tx_msgs_dir, rb_name)
            rc = do_roadblock(roadblock_id = roadblock_id,
                              follower_id = endpoint_label,
                              label = rb_name,
                              timeout = timeout,
                              messages = user_msgs_file,
                              redis_password = roadblock_password,
                              msgs_dir = roadblock_messages_dir,
                              connection_watchdog = roadblock_connection_watchdog)
            quit,abort = evaluate_roadblock(quit, abort, rb_name, rc, iteration_sample, engine_rx_msgs_dir, max_sample_failures)

            rb_name = "%s%s" % (rb_prefix, "infra-start-end")
            user_msgs_file = prepare_roadblock_user_msgs_file(iteration_sample_dir, engine_tx_msgs_dir, rb_name)
            rc = do_roadblock(roadblock_id = roadblock_id,
                              follower_id = endpoint_label,
                              label = rb_name,
                              timeout = timeout,
                              messages = user_msgs_file,
                              redis_password = roadblock_password,
                              msgs_dir = roadblock_messages_dir,
                              connection_watchdog = roadblock_connection_watchdog)
            quit,abort = evaluate_roadblock(quit, abort, rb_name, rc, iteration_sample, engine_rx_msgs_dir, max_sample_failures)
            ####################################################################
            rb_name = "%s%s" % (rb_prefix, "server-start-begin")
            user_msgs_file = prepare_roadblock_user_msgs_file(iteration_sample_dir, engine_tx_msgs_dir, rb_name)
            rc = do_roadblock(roadblock_id = roadblock_id,
                              follower_id = endpoint_label,
                              label = rb_name,
                              timeout = timeout,
                              messages = user_msgs_file,
                              redis_password = roadblock_password,
                              msgs_dir = roadblock_messages_dir,
                              connection_watchdog = roadblock_connection_watchdog)
            quit,abort = evaluate_roadblock(quit, abort, rb_name, rc, iteration_sample, engine_rx_msgs_dir, max_sample_failures)

            rb_name = "%s%s" % (rb_prefix, "server-start-end")
            user_msgs_file = prepare_roadblock_user_msgs_file(iteration_sample_dir, engine_tx_msgs_dir, rb_name)
            rc = do_roadblock(roadblock_id = roadblock_id,
                              follower_id = endpoint_label,
                              label = rb_name,
                              timeout = timeout,
                              messages = user_msgs_file,
                              redis_password = roadblock_password,
                              msgs_dir = roadblock_messages_dir,
                              connection_watchdog = roadblock_connection_watchdog)
            quit,abort = evaluate_roadblock(quit, abort, rb_name, rc, iteration_sample, engine_rx_msgs_dir, max_sample_failures)
            ####################################################################
            rb_name = "%s%s" % (rb_prefix, "endpoint-start-begin")
            user_msgs_file = prepare_roadblock_user_msgs_file(iteration_sample_dir, engine_tx_msgs_dir, rb_name)
            rc = do_roadblock(roadblock_id = roadblock_id,
                              follower_id = endpoint_label,
                              label = rb_name,
                              timeout = timeout,
                              messages = user_msgs_file,
                              redis_password = roadblock_password,
                              msgs_dir = roadblock_messages_dir,
                              connection_watchdog = roadblock_connection_watchdog)
            quit,abort = evaluate_roadblock(quit, abort, rb_name, rc, iteration_sample, engine_rx_msgs_dir, max_sample_failures)

            callback = "test-start"
            engine_init_msgs = None
            if callback in callbacks and callbacks[callback] is not None:
                logger.info("Calling endpoint specified callback for '%s'" % (callback))
                engine_init_msgs = callbacks[callback](roadblock_messages_dir, test_id, engine_tx_msgs_dir)
            else:
                logger.info("Calling endpoint did not specify a callback for '%s'" % (callback))

            rb_name = "%s%s" % (rb_prefix, "endpoint-start-end")
            user_msgs_file = prepare_roadblock_user_msgs_file(iteration_sample_dir, engine_tx_msgs_dir, rb_name)
            rc = do_roadblock(roadblock_id = roadblock_id,
                              follower_id = endpoint_label,
                              label = rb_name,
                              timeout = timeout,
                              messages = user_msgs_file,
                              redis_password = roadblock_password,
                              msgs_dir = roadblock_messages_dir,
                              connection_watchdog = roadblock_connection_watchdog)
            quit,abort = evaluate_roadblock(quit, abort, rb_name, rc, iteration_sample, engine_rx_msgs_dir, max_sample_failures)
            ####################################################################
            rb_name = "%s%s" % (rb_prefix, "client-start-begin")
            user_msgs_file = prepare_roadblock_user_msgs_file(iteration_sample_dir, engine_tx_msgs_dir, rb_name)
            rc = do_roadblock(roadblock_id = roadblock_id,
                              follower_id = endpoint_label,
                              label = rb_name,
                              timeout = timeout,
                              messages = user_msgs_file,
                              redis_password = roadblock_password,
                              msgs_dir = roadblock_messages_dir,
                              connection_watchdog = roadblock_connection_watchdog)
            quit,abort = evaluate_roadblock(quit, abort, rb_name, rc, iteration_sample, engine_rx_msgs_dir, max_sample_failures)

            msgs_log_file = roadblock_messages_dir + "/" + rb_name + ".json"
            path = Path(msgs_log_file)
            if path.exists() and path.is_file():
                msgs_json,err = load_json_file(msgs_log_file)
                if not msgs_json is None:
                    new_timeout = None
                    if "received" in msgs_json:
                        for msg in msgs_json["received"]:
                            if msg["payload"]["message"]["command"] == "user-object" and "timeout" in msg["payload"]["message"]["user-object"]:
                                new_timeout = msg["payload"]["message"]["user-object"]["timeout"]
                                break
                    if new_timeout is None:
                        logger.warning("Could not find new client-start-end timeout value")
                    else:
                        if new_timeout == "unbounded":
                            logger.info("A client engine has indicated it will be running an unbounded workload")
                        else:
                            timeout = int(new_timeout)
                            logger.info("Found new client-start-end timeout value: %d" % (timeout))
                else:
                    logger.error("Failed to load %s due to error '%s'" % (msgs_log_file, str(err)))
            else:
                logger.warning("Could not find %s" % (msgs_log_file))

            rb_name = "%s%s" % (rb_prefix, "client-start-end")
            user_msgs_file = prepare_roadblock_user_msgs_file(iteration_sample_dir, engine_tx_msgs_dir, rb_name)
            rc = do_roadblock(roadblock_id = roadblock_id,
                              follower_id = endpoint_label,
                              label = rb_name,
                              timeout = timeout,
                              messages = user_msgs_file,
                              redis_password = roadblock_password,
                              msgs_dir = roadblock_messages_dir,
                              connection_watchdog = roadblock_connection_watchdog)
            quit,abort = evaluate_roadblock(quit, abort, rb_name, rc, iteration_sample, engine_rx_msgs_dir, max_sample_failures)
            ####################################################################
            if timeout != roadblock_timeouts["default"]:
                timeout = roadblock_timeouts["default"]
                logger.info("Resetting timeout value: %s" % (timeout))

            rb_name = "%s%s" % (rb_prefix, "client-stop-begin")
            user_msgs_file = prepare_roadblock_user_msgs_file(iteration_sample_dir, engine_tx_msgs_dir, rb_name)
            rc = do_roadblock(roadblock_id = roadblock_id,
                              follower_id = endpoint_label,
                              label = rb_name,
                              timeout = timeout,
                              messages = user_msgs_file,
                              redis_password = roadblock_password,
                              msgs_dir = roadblock_messages_dir,
                              connection_watchdog = roadblock_connection_watchdog)
            quit,abort = evaluate_roadblock(quit, abort, rb_name, rc, iteration_sample, engine_rx_msgs_dir, max_sample_failures)

            rb_name = "%s%s" % (rb_prefix, "client-stop-end")
            user_msgs_file = prepare_roadblock_user_msgs_file(iteration_sample_dir, engine_tx_msgs_dir, rb_name)
            rc = do_roadblock(roadblock_id = roadblock_id,
                              follower_id = endpoint_label,
                              label = rb_name,
                              timeout = timeout,
                              messages = user_msgs_file,
                              redis_password = roadblock_password,
                              msgs_dir = roadblock_messages_dir,
                              connection_watchdog = roadblock_connection_watchdog)
            quit,abort = evaluate_roadblock(quit, abort, rb_name, rc, iteration_sample, engine_rx_msgs_dir, max_sample_failures)
            ####################################################################
            rb_name = "%s%s" % (rb_prefix, "endpoint-stop-begin")
            user_msgs_file = prepare_roadblock_user_msgs_file(iteration_sample_dir, engine_tx_msgs_dir, rb_name)
            rc = do_roadblock(roadblock_id = roadblock_id,
                              follower_id = endpoint_label,
                              label = rb_name,
                              timeout = timeout,
                              messages = user_msgs_file,
                              redis_password = roadblock_password,
                              msgs_dir = roadblock_messages_dir,
                              connection_watchdog = roadblock_connection_watchdog)
            quit,abort = evaluate_roadblock(quit, abort, rb_name, rc, iteration_sample, engine_rx_msgs_dir, max_sample_failures)

            rb_name = "%s%s" % (rb_prefix, "endpoint-stop-end")
            user_msgs_file = prepare_roadblock_user_msgs_file(iteration_sample_dir, engine_tx_msgs_dir, rb_name)
            rc = do_roadblock(roadblock_id = roadblock_id,
                              follower_id = endpoint_label,
                              label = rb_name,
                              timeout = timeout,
                              messages = user_msgs_file,
                              redis_password = roadblock_password,
                              msgs_dir = roadblock_messages_dir,
                              connection_watchdog = roadblock_connection_watchdog)
            quit,abort = evaluate_roadblock(quit, abort, rb_name, rc, iteration_sample, engine_rx_msgs_dir, max_sample_failures)
            ####################################################################
            rb_name = "%s%s" % (rb_prefix, "server-stop-begin")
            user_msgs_file = prepare_roadblock_user_msgs_file(iteration_sample_dir, engine_tx_msgs_dir, rb_name)
            rc = do_roadblock(roadblock_id = roadblock_id,
                              follower_id = endpoint_label,
                              label = rb_name,
                              timeout = timeout,
                              messages = user_msgs_file,
                              redis_password = roadblock_password,
                              msgs_dir = roadblock_messages_dir,
                              connection_watchdog = roadblock_connection_watchdog)
            quit,abort = evaluate_roadblock(quit, abort, rb_name, rc, iteration_sample, engine_rx_msgs_dir, max_sample_failures)

            callback = "test-stop"
            engine_init_msgs = None
            if callback in callbacks and callbacks[callback] is not None:
                logger.info("Calling endpoint specified callback for '%s'" % (callback))
                engine_init_msgs = callbacks[callback](test_id)
            else:
                logger.info("Calling endpoint did not specify a callback for '%s'" % (callback))

            rb_name = "%s%s" % (rb_prefix, "server-stop-end")
            user_msgs_file = prepare_roadblock_user_msgs_file(iteration_sample_dir, engine_tx_msgs_dir, rb_name)
            rc = do_roadblock(roadblock_id = roadblock_id,
                              follower_id = endpoint_label,
                              label = rb_name,
                              timeout = timeout,
                              messages = user_msgs_file,
                              redis_password = roadblock_password,
                              msgs_dir = roadblock_messages_dir,
                              connection_watchdog = roadblock_connection_watchdog)
            quit,abort = evaluate_roadblock(quit, abort, rb_name, rc, iteration_sample, engine_rx_msgs_dir, max_sample_failures)
            ####################################################################
            rb_name = "%s%s" % (rb_prefix, "infra-stop-begin")
            user_msgs_file = prepare_roadblock_user_msgs_file(iteration_sample_dir, engine_tx_msgs_dir, rb_name)
            rc = do_roadblock(roadblock_id = roadblock_id,
                              follower_id = endpoint_label,
                              label = rb_name,
                              timeout = timeout,
                              messages = user_msgs_file,
                              redis_password = roadblock_password,
                              msgs_dir = roadblock_messages_dir,
                              connection_watchdog = roadblock_connection_watchdog)
            quit,abort = evaluate_roadblock(quit, abort, rb_name, rc, iteration_sample, engine_rx_msgs_dir, max_sample_failures)

            rb_name = "%s%s" % (rb_prefix, "infra-stop-end")
            user_msgs_file = prepare_roadblock_user_msgs_file(iteration_sample_dir, engine_tx_msgs_dir, rb_name)
            rc = do_roadblock(roadblock_id = roadblock_id,
                              follower_id = endpoint_label,
                              label = rb_name,
                              timeout = timeout,
                              messages = user_msgs_file,
                              redis_password = roadblock_password,
                              msgs_dir = roadblock_messages_dir,
                              connection_watchdog = roadblock_connection_watchdog)
            quit,abort = evaluate_roadblock(quit, abort, rb_name, rc, iteration_sample, engine_rx_msgs_dir, max_sample_failures)
            ####################################################################

            sample_result = None
            if iteration_sample["attempt-fail"] == 0 and not abort and not quit:
                iteration_sample["complete"] = True
                sample_result = "successfully"
            else:
                sample_result = "unsuccessfully"

                if abort:
                    logger.warning("An abort signal has been encountered for this sample")

                if quit:
                    logger.error("A quit signal has been encountered")

                abort = False

            logger.info("Completed iteration %d sample %d (test %d of %d) attempt number %d of %d %s" %
                     (
                         iteration_sample["iteration-id"],
                         iteration_sample["sample-id"],
                         current_test,
                         len(iteration_sample_data),
                         iteration_sample["attempt-num"],
                         max_sample_failures,
                         sample_result
                     ))

    logger.info("Final summary of iteration sample data:\n%s" % (dump_json(iteration_sample_data)))

    return 0

def process_options():
    """
    Handle the CLI argument parsing options

    Args:
        None

    Globals:
        None

    Returns:
        args (namespace): The CLI parameters
    """
    parser = argparse.ArgumentParser(description = "Endpoint to run 1 or more engines on 1 or more remotehost systems",
                                     formatter_class = argparse.ArgumentDefaultsHelpFormatter)

    parser.add_argument("--base-run-dir",
                        dest = "base_run_dir",
                        help = "The base directory where the run (and all it's components, data, results, etc.) are stored.",
                        required = True,
                        type = str)

    parser.add_argument("--crucible-dir",
                        dest = "crucible_dir",
                        help = "Path to the root of the crucible project directory.",
                        required = True,
                        type = str)

    parser.add_argument("--endpoint-deploy-timeout",
                        dest = "endpoint_deploy_timeout",
                        help = "How long should the timeout be for the endpoint deployment phase.",
                        required = False,
                        type = int,
                        default = 300)

    parser.add_argument("--endpoint-index",
                        dest = "endpoint_index",
                        help = "What is the index into the run-file's endpoints array that is assigned to this instance of the endpoint.",
                        required = True,
                        type = int)

    parser.add_argument("--endpoint-label",
                        dest = "endpoint_label",
                        help = "The name assigned to the endpoint, likely in the form <endpoint-type>-<id>.",
                        required = True,
                        type = str)

    parser.add_argument("--engine-script-start-timeout",
                        dest = "engine_script_start_timeout",
                        help = "How long should the timeout be for the engine start phase.",
                        required = False,
                        type = int,
                        default = 300)

    parser.add_argument("--engine-topology-file",
                        dest = "engine_topology_file",
                        help = "Path to the Rickshaw-generated benchmark engine topology metadata file.",
                        required = False,
                        type = str)

    parser.add_argument("--image-map",
                        dest = "image_map",
                        help = "Path to the image-map.json file mapping benchmarks and tools to container image URLs.",
                        required = False,
                        type = str)

    parser.add_argument("--log-level",
                        dest = "log_level",
                        help = "Allow the user to control the degree of verbosity of the output.",
                        required = False,
                        type = str,
                        choices = [ "debug", "normal", "verbose", "verbose-debug" ],
                        default = "normal")

    parser.add_argument("--max-sample-failures",
                        dest = "max_sample_failures",
                        help = "The maximum number of times an iteration's samples can fail before the iteration fails.",
                        required = False,
                        type = int,
                        default = 1)

    parser.add_argument("--packrat-dir",
                        dest = "packrat_dir",
                        help = "Path to the packrat directory so that the endpoint can use it.",
                        required = False,
                        type = str)

    parser.add_argument("--rickshaw-dir",
                        dest = "rickshaw_dir",
                        help = "Path to the root of the rickshaw project directory.",
                        required = True,
                        type = str)

    parser.add_argument("--roadblock-id",
                        dest = "roadblock_id",
                        help = "The roadblock ID to use to build roadblock names.",
                        required = False,
                        type = str)

    parser.add_argument("--roadblock-passwd",
                        dest = "roadblock_passwd",
                        help = "The password to pass to roadblock to make redis connections.",
                        required = False,
                        type = str)

    parser.add_argument("--run-id",
                        dest = "run_id",
                        help = "The run identifier (generally a UUID) that is assigned to the run.",
                        required = False,
                        type = str)

    parser.add_argument("--run-file",
                        dest = "run_file",
                        help = "The user supplied run-file that specifies all settings for the run.",
                        required = True,
                        type = str)

    parser.add_argument("--validate",
                        dest = "validate",
                        help = "Signal that endpoint validation should be performed instead of actually running the endpoint.",
                        required = False,
                        action = "store_true")

    args = parser.parse_args()

    return args

def init_settings(settings, args):
    """
    Initialize the basic settings that are used throughout the script

    Args:
        settings (dict): the one data structure to rule then all
        args (namespace): the script's CLI parameters

    Globals:
        logger: a logger instance

    Returns:
        settings (dict): the one data structure to rule then all
    """
    logger.info("Initializing settings based on CLI parameters")

    settings["dirs"] = dict()

    settings["dirs"]["local"] = {
        "base": args.base_run_dir,
        "conf": args.base_run_dir + "/config",
        "run": args.base_run_dir + "/run"
    }
    settings["dirs"]["local"]["engine"] = settings["dirs"]["local"]["run"] + "/engine"
    settings["dirs"]["local"]["endpoint"] = settings["dirs"]["local"]["run"] + "/endpoint/" + args.endpoint_label
    settings["dirs"]["local"]["sysinfo"] = settings["dirs"]["local"]["run"] + "/sysinfo/endpoint/" + args.endpoint_label
    settings["dirs"]["local"]["tool-cmds"] = settings["dirs"]["local"]["conf"] + "/tool-cmds"
    settings["dirs"]["local"]["engine-conf"] = settings["dirs"]["local"]["conf"] + "/engine"
    settings["dirs"]["local"]["engine-cmds"] = settings["dirs"]["local"]["engine-conf"] + "/bench-cmds"
    settings["dirs"]["local"]["engine-logs"] = settings["dirs"]["local"]["engine"] + "/logs"
    settings["dirs"]["local"]["roadblock-msgs"] = settings["dirs"]["local"]["endpoint"] + "/roadblock-msgs"

    remote_base = "/var/lib/crucible"
    settings["dirs"]["remote"] = {
        "base": remote_base,
        "run": remote_base + "/" + args.endpoint_label + "_" + args.run_id
    }
    settings["dirs"]["remote"]["cfg"] = settings["dirs"]["remote"]["run"] + "/cfg"
    settings["dirs"]["remote"]["logs"] = settings["dirs"]["remote"]["run"] + "/logs"
    settings["dirs"]["remote"]["data"] = settings["dirs"]["remote"]["run"] + "/data"
    settings["dirs"]["remote"]["sysinfo"] = settings["dirs"]["remote"]["run"] + "/sysinfo"
    settings["dirs"]["remote"]["tmp"] = settings["dirs"]["remote"]["data"] + "/tmp"

    log_settings(settings, mode = "dirs")

    logger.info("Initializing misc settings")

    settings["misc"] = dict()

    settings["misc"]["run-id"] = args.run_id

    settings["misc"]["debug-output"] = False
    if args.log_level == "debug":
        settings["misc"]["debug-output"] = True

    logger.info("Loading image map")
    settings["misc"]["image-map"] = dict()
    if args.image_map:
        with open(args.image_map, "r") as fh:
            settings["misc"]["image-map"] = json.load(fh)
        for bench, role_map in settings["misc"]["image-map"].items():
            for engine_role, userenv_map in role_map.items():
                for userenv, arch_map in userenv_map.items():
                    for arch, image_info in arch_map.items():
                        logger.info("Adding %s to role %s userenv %s arch %s for bench %s to image-map",
                                    image_info["image"], engine_role, userenv, arch, bench)

    log_settings(settings, mode = "misc")

    return settings

def log_settings(settings, mode = "all", endpoint_index = None):
    """
    Log the current requested contents of the settings data structure

    Args:
        settings (dict): the one data structure to rule them all
        mode (str): which piece of the settings dict to log
        endpoint_index (int): the index of the endpoint to log

    Globals:
        logger: a logger instance

    Returns:
        None
    """
    match mode:
        case "benchmark-mapping":
            return logger.info("settings[benchmark-mapping]:\n%s" % (dump_json(settings["engines"]["benchmark-mapping"])), stacklevel = 2)
        case "engine-topology":
            return logger.info("settings[engine-topology]:\n%s" % (dump_json(settings["engines"]["topology"])), stacklevel = 2)
        case "crucible":
            return logger.info("settings[crucible]:\n%s" % (dump_json(settings["crucible"])), stacklevel = 2)
        case "engines":
            return logger.info("settings[engines]:\n%s" % (dump_json(settings["engines"])), stacklevel = 2)
        case "misc":
            return logger.info("settings[misc]:\n%s" % (dump_json(settings["misc"])), stacklevel = 2)
        case "dirs":
            return logger.info("settings[dirs]:\n%s" % (dump_json(settings["dirs"])), stacklevel = 2)
        case "endpoint":
            return logger.info("settings[endpoint]:\n%s" % (dump_json(settings["run-file"]["endpoints"][endpoint_index])), stacklevel = 2)
        case "rickshaw":
            return logger.info("settings[rickshaw]:\n%s" % (dump_json(settings["rickshaw"])), stacklevel = 2)
        case "run-file":
            return logger.info("settings[run-file]:\n%s" % (dump_json(settings["run-file"])), stacklevel = 2)
        case "all" | _:
            return logger.info("settings:\n%s" % (dump_json(settings)), stacklevel = 2)

def load_settings(settings, endpoint_name = None, run_file = None, rickshaw_dir = None, endpoint_index = None, endpoint_normalizer_callback = None, crucible_dir = None, engine_topology_file = None):
    """
    Load settings from config multiple config files

    Args:
        settings (dict): the one data structure to rule them all
        endpoint_name (str): the name of the endpoint
        run_file (str): the JSON run-file
        rickshaw_dir (str): the path to the rickshaw directory
        endpoint_index (str): the index into the run-file's endpoint object for this endpoint instance
        endpoint_normalizer_callback (func): the endpoint specific function to call to normalize the endpoint settings
        crucible_dir (str): the path to the crucible directory

    Globals:
        logger: a logger instance

    Returns:
        settings (dict): the one data structure to rule them all
    """
    logger.info("Loading settings from config files")

    settings["crucible"] = dict()
    if crucible_dir is not None:
        crucible_registries_file = crucible_dir + "/config/registries.json"
        crucible_registries_schema_file = crucible_dir + "/schema/registries.json"
        settings["crucible"]["registries"],err = load_json_file(crucible_registries_file)
        if settings["crucible"]["registries"] is None:
            logger.error("Failed to load crucible registries information from %s with error '%s'" % (crucible_registries_file, err))
            return None
        else:
            logger.info("Loaded crucible registries information from %s" % (crucible_registries_file))

        valid,err = validate_schema(settings["crucible"]["registries"], crucible_registries_schema_file)
        if not valid:
            logger.error("JSON validation failed for crucible registries information with error '%s'" % (err))
            return None
        else:
            logger.info("JSON validation for crucible registries information passed")

        log_settings(settings, mode = "crucible")

    rickshaw_settings_file = settings["dirs"]["local"]["conf"] + "/rickshaw-settings.json.xz"
    rickshaw_settings_schema_file = rickshaw_dir + "/schema/rickshaw-settings.json"
    settings["rickshaw"],err = load_json_file(rickshaw_settings_file, uselzma = True)
    if settings["rickshaw"] is None:
        logger.error("Failed to load rickshaw-settings from %s with error '%s'" % (rickshaw_settings_file, err))
        return None
    else:
        logger.info("Loaded rickshaw-settings from %s" % (rickshaw_settings_file))

    valid,err = validate_schema(settings["rickshaw"], rickshaw_settings_schema_file)
    if not valid:
        logger.error("JSON validation failed for rickshaw-settings with error '%s'" % (err))
        return None
    else:
        logger.info("JSON validation for rickshaw-settings passed")

    log_settings(settings, mode = "rickshaw")

    settings["run-file"],err = load_json_file(run_file)
    if settings["run-file"] is None:
        logger.error("Failed to load run-file from %s with error '%s'" % (run_file, err))
        return None
    else:
        logger.info("Loaded run-file from %s" % (run_file))

    valid, err = validate_schema(settings["run-file"], rickshaw_dir + "/schema/run-file.json")
    if not valid:
        logger.error("JSON validation failed for run-file")
        return None
    else:
        logger.info("First level JSON validation for run-file passed")

    valid, err = validate_schema(settings["run-file"]["endpoints"][endpoint_index], rickshaw_dir + "/schema/" + endpoint_name + ".json")
    if not valid:
        logger.error("JSON validation failed for remotehosts endpoint at index %d in run-file" % (endpoint_index))
        return None
    else:
        logger.info("Endpoint specific JSON validation for remotehosts endpoint at index %d in run-file passed" % (endpoint_index))

    log_settings(settings, mode = "run-file")

    logger.info("Normalizing endpoint settings")
    settings["run-file"]["endpoints"][endpoint_index] = endpoint_normalizer_callback(endpoint = settings["run-file"]["endpoints"][endpoint_index], rickshaw = settings["rickshaw"])
    log_settings(settings, mode = "endpoint", endpoint_index = endpoint_index)

    logger.info("Building benchmark engine mapping")
    if not "engines" in settings:
        settings["engines"] = dict()
    settings["engines"]["benchmark-mapping"] = build_benchmark_engine_mapping(settings["run-file"]["benchmarks"])
    log_settings(settings, mode = "benchmark-mapping")

    settings["engines"]["topology"] = {}
    if engine_topology_file:
        settings["engines"]["topology"],err = load_json_file(engine_topology_file)
        if settings["engines"]["topology"] is None:
            logger.error("Failed to load benchmark engine topology from %s with error '%s'" % (engine_topology_file, err))
            return None
        log_settings(settings, mode = "engine-topology")

    logger.info("Loading SSH private key into misc settings")
    settings["misc"]["ssh-private-key"] = ""
    try:
        with open(settings["dirs"]["local"]["conf"] + "/ssh/" + settings["misc"]["run-id"], "r", encoding = "ascii") as ssh_private_key:
            for line in ssh_private_key:
                line = re.sub(r"\n", r"\\n", line)
                settings["misc"]["ssh-private-key"] += line
    except IOError as e:
        logger.error("Failed to load the SSH private key [%s]" % (e))
        return None

    log_settings(settings, mode = "misc")

    return settings

def create_local_dirs(settings):
    """
    Create the basic local directories

    Args:
        settings (dict): the one data structure to rule them all

    Globals:
        logger: a logger instance

    Returns:
        0
    """
    logger.info("Creating local directories")
    my_make_dirs(settings["dirs"]["local"]["run"])
    my_make_dirs(settings["dirs"]["local"]["engine-logs"])
    my_make_dirs(settings["dirs"]["local"]["roadblock-msgs"])
    my_make_dirs(settings["dirs"]["local"]["sysinfo"])
    return 0

def get_profiler(settings, profiler_id):
    """
    Get the profiler that a specific profiler engine should be running from the profiler mapping

    Args:
        settings (dict): the one data structure to rule then all
        profiler_id (str): A tool/profiler engine's ID

    Globals:
        None

    Returns:
        str: The name of the tool to run if the profiler_id is found in the mapping
        or
        None: If the profiler_id is not found in the mapping
    """
    for profiler_key in settings["engines"]["profiler-mapping"].keys():
        if profiler_id in settings["engines"]["profiler-mapping"][profiler_key]["ids"]:
            return settings["engines"]["profiler-mapping"][profiler_key]["name"]

    return None

def get_benchmark(settings, benchmark_id):
    """
    Get the benchmark that a specific benchmark engine should be running from the benchmark mapping

    Args:
        settings (dict): the one data structure to rule then all
        benchmark_id (str): A benchmark engine's ID

    Globals:
        None

    Returns:
        str: The name of the benchmark to run if the benchmark_id is found in the mapping
        or
        None: If the benchmark)id is not found in the mapping
    """
    for benchmark_key in settings["engines"]["benchmark-mapping"].keys():
        if benchmark_id in settings["engines"]["benchmark-mapping"][benchmark_key]["ids"]:
            return settings["engines"]["benchmark-mapping"][benchmark_key]["name"]

    return None

def get_image(settings, image_role, engine_role, userenv, arch=None):
    """
    Get the image that is used to run a specific benchmark/tool

    Args:
        settings (dict): the one data structure to rule then all
        image_role (str): The tool or benchmark whose container image is being asked for
        engine_role (str): The engine role ('client', 'server', or 'all')
        userenv (str): The userenv whose container image is being asked for
        arch (str): The target CPU architecture (e.g., 'x86_64', 'aarch64').
                    If None, falls back to legacy non-arch-keyed lookup.

    Globals:
        logger: a logger instance

    Returns:
        dict: Image info with 'image' key (URL) and optional 'auth-file' key
        or
        None: If no matching container image can be located
    """
    if image_role not in settings["misc"]["image-map"]:
        logger.error("Could not find image_role %s in image-map" % (image_role))
        return None

    bench_map = settings["misc"]["image-map"][image_role]

    if engine_role not in bench_map:
        logger.error("Could not find engine_role %s in image-map[%s]" % (engine_role, image_role))
        return None

    role_map = bench_map[engine_role]
    userenv_map = role_map.get(userenv)
    if userenv_map is None:
        if engine_role != "all":
            for avail_userenv in role_map:
                userenv_map = role_map[avail_userenv]
                break
        if userenv_map is None:
            logger.error("Could not find userenv %s in image-map[%s][%s]" % (userenv, image_role, engine_role))
            return None

    if arch and arch in userenv_map:
        return userenv_map[arch]
    elif arch:
        logger.error("Could not find arch %s in image-map[%s][%s][%s]" % (arch, image_role, engine_role, userenv))
        return None
    else:
        logger.error("No arch specified for image-map lookup of %s / %s / %s" % (image_role, engine_role, userenv))
        return None

def get_engine_id_image(settings, role, id, userenv, arch=None):
    """
    Get the image associated with a specific engine role and ID

    Args:
        settings (dict): the one data structure to rule then all
        role (str): The engine's role ('client', 'server', 'profiler', 'worker', 'master')
        id (str, int): The engine's ID
        userenv (str): The engine's userenv
        arch (str): The target CPU architecture (e.g., 'x86_64', 'aarch64').
                    If None, falls back to non-arch-keyed lookup.

    Globals:
        None

    Returns:
        dict: Image info with 'image' key (URL) and optional 'auth-file' key
        or
        None: If no container image was located for the specified engine
    """

    image_info = None
    match role:
        case "profiler" | "worker" | "master":
            image_role = get_profiler(settings, id)
        case _:
            image_role = get_benchmark(settings, id)
    if image_role is not None:
        bench_map = settings["misc"]["image-map"].get(image_role, {})
        if role in bench_map:
            engine_role = role
        else:
            engine_role = "all"
        image_info = get_image(settings, image_role, engine_role, userenv, arch=arch)
    return image_info

def get_profiler_userenv(settings, id):
    """
    Get the userenv associated with a specific profiler (via it's ID)

    Args:
        settings (dict): the one data structure to rule then all
        id (str): The profiler engine's ID

    Globals:
        logger: a logger instance

    Returns:
        userenv (str): The userenv that the specified profiler engine ID should use
        or
        None: If no userenv was found for the specified profiler engine ID
    """
    profiler_name = None
    for profiler in settings["engines"]["profiler-mapping"].keys():
        if id in settings["engines"]["profiler-mapping"][profiler]["ids"]:
            profiler_name = settings["engines"]["profiler-mapping"][profiler]["name"]

    if profiler_name is None:
        logger.error("Could not find profiler name for id %s" % (id))
    else:
        if profiler_name in settings["misc"]["image-map"]:
            bench_map = settings["misc"]["image-map"][profiler_name]
            role_map = bench_map.get("all", {})
            if len(role_map) == 1:
                for userenv in role_map.keys():
                    return userenv
            else:
                if len(role_map) == 0:
                    logger.error("Found no possible userenv for profiler %s" % (profiler_name))
                else:
                    logger.error("Found more than one possible userenv for profiler %s" % (profiler_name))
        logger.error("Could not find profiler %s in image-map" % (profiler_name))

    return None

_engine_pairing_cache = None

def get_engine_buddy(engine_label, settings):
    """Look up an engine's buddy from the pairing manifest."""
    global _engine_pairing_cache
    if _engine_pairing_cache is None:
        pairing_file = os.path.join(
            settings["dirs"]["local"]["engine-conf"], "pairing.json")
        if os.path.exists(pairing_file):
            _engine_pairing_cache, _ = load_json_file(pairing_file)
        if _engine_pairing_cache is None:
            _engine_pairing_cache = {}
    if engine_label in _engine_pairing_cache:
        return _engine_pairing_cache[engine_label]
    return re.sub(r"^(server|client)",
                  lambda m: "client" if m.group(1) == "server" else "server",
                  engine_label)

def base64_encode(string):
    """
    Convert a string to base64 encoding

    Args:
        string (str): the input string to convert

    Globals:
        None

    Returns:
        b64 (str): the base64 encoded string
    """
    str_bytes = string.encode("utf-8")
    b64_bytes = base64.b64encode(str_bytes)
    b64_string = b64_bytes.decode("utf-8")

    return b64_string

def sha256_hash(string):
    """
    Convert a string to a sha256 hash

    Args:
        string (str): the input string to convert

    Globals:
        None

    Returns:
        sha256_string (str): the sha256 hash string
    """
    str_bytes = string.encode("utf-8")
    sha256_obj = hashlib.sha256(str_bytes)
    sha256_string = sha256_obj.hexdigest()

    return sha256_string
