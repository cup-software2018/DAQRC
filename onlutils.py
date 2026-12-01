import os
import sys
import time
import yaml
import zmq
import json
import logging
from logging.handlers import RotatingFileHandler
import subprocess
import onlconsts

# Reuse global ZeroMQ Context for better efficiency
_ctx = zmq.Context.instance()


def get_logger(name, log_file=None):
    """
    Creates and configures a standard Python logger.
    Logs are saved to a file (and routed to GUI in rc.py). Terminal output is disabled.
    """
    logger = logging.getLogger(name)

    if not logger.handlers:
        logger.setLevel(logging.DEBUG)

        # Format: [YYYY-MM-DD HH:MM:SS] [MODULE_NAME] [LOG_LEVEL] Message
        formatter = logging.Formatter(
            '[%(asctime)s] [%(name)s] [%(levelname)s] %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )

        # File Handler (for saving to file, max 5MB per file with 3 backups)
        if log_file:
            file_handler = RotatingFileHandler(
                log_file, maxBytes=5*1024*1024, backupCount=3)
            file_handler.setLevel(logging.DEBUG)
            file_handler.setFormatter(formatter)
            logger.addHandler(file_handler)

    return logger


# Create an internal logger for onlutils itself
log = get_logger("ONLUTILS")


def get_state(status):
    """
    Extracts the current state from the bitmask.
    Matches C++ RUNSTATE::GetState logic.
    """
    try:
        status = int(status)
    except (ValueError, TypeError):
        return 0

    for n in range(1, 17):
        if status & (1 << n):
            return n
    return 0


def check_state(status, state):
    """
    Checks if a specific state bit is set.
    Matches C++ RUNSTATE::CheckState logic.
    """
    try:
        status = int(status)
    except (ValueError, TypeError):
        return False

    return bool(status & (1 << state))


def check_error(status):
    """
    Checks if the error bit is set.
    Matches C++ RUNSTATE::CheckError logic.
    """
    try:
        status = int(status)
    except (ValueError, TypeError):
        return False

    return bool(status & (1 << onlconsts.kERROR))


def get_connection(endpoint, sock_type=zmq.REQ):
    """
    Creates and connects a ZeroMQ socket.
    Timeout is now handled by poll() in send_daq_cmd.
    """
    sock = _ctx.socket(sock_type)
    sock.setsockopt(zmq.LINGER, 0)
    sock.connect(endpoint)
    return sock


def send_daq_cmd(sock, cmd_string, extra_data=None, timeout_ms=200):
    """
    Sends a JSON command and uses poll() to prevent GUI freezing.
    Returns parsed JSON or None if timeout/error occurs.
    """
    if sock is None:
        return None

    req = {"command": cmd_string}
    if extra_data:
        req.update(extra_data)

    try:
        sock.send_json(req)

        if sock.poll(timeout=timeout_ms) == 0:
            return None

        reply = sock.recv_json()
        return reply
    except Exception as e:
        log.error("ZMQ send/recv exception on command '%s': %s", cmd_string, e)
        return None


def query_runstate(endpoint, sock=None):
    """
    Queries the DAQ server for its current status using JSON over ZMQ.
    Returns: (status_code, socket_object)
    """
    if sock is None:
        sock = get_connection(endpoint)

    reply = send_daq_cmd(sock, onlconsts.kQUERYDAQSTATUS)

    if reply is None or reply.get("status") != "ok":
        if sock:
            sock.close()
        return onlconsts.kDOWN, None

    run_status = reply.get("run_status", onlconsts.kDOWN)

    return run_status, sock


def run_ssh_cmd(cmd, host='localhost'):
    """
    Executes a shell command on a remote host via SSH.
    Waits for the process to complete and checks the return code.
    Returns a tuple: (success: bool, result_or_error)
    """
    log.debug("Executing SSH command on %s: %s", host, cmd)

    ssh = subprocess.Popen(['ssh', host, cmd],
                           shell=False,
                           stdout=subprocess.PIPE,
                           stderr=subprocess.PIPE)

    stdout_data, stderr_data = ssh.communicate()

    if ssh.returncode != 0:
        error_msg = stderr_data.decode('utf-8').strip()
        if not error_msg:
            error_msg = stdout_data.decode('utf-8').strip()

        log.warning("SSH command failed on %s (Return code: %d). Error: %s",
                    host, ssh.returncode, error_msg)
        return False, error_msg

    if not stdout_data:
        log.debug("SSH command succeeded on %s but produced no stdout.", host)
        return True, []

    decoded_output = stdout_data.decode('utf-8')
    result = [line for line in decoded_output.splitlines() if line]

    return True, result


def load_run_config(config_file):
    """Loads a run config and merges its Include files into it."""
    def merge_dicts(base, update):
        for key, val in update.items():
            if key in base:
                if isinstance(base[key], dict) and isinstance(val, dict):
                    merge_dicts(base[key], val)
                elif isinstance(base[key], list) and isinstance(val, list):
                    base[key].extend(val)
                else:
                    base[key] = val
            else:
                base[key] = val
        return base

    with open(config_file, 'r', encoding='utf-8') as fp:
        main_config = yaml.safe_load(fp) or {}

    if 'Include' in main_config and isinstance(main_config['Include'], list):
        config_dir = os.path.dirname(os.path.abspath(config_file))
        for inc_file in main_config['Include']:
            if not os.path.isabs(inc_file):
                inc_file = os.path.join(config_dir, inc_file)
            with open(inc_file, 'r', encoding='utf-8') as inc_fp:
                inc_data = yaml.safe_load(inc_fp) or {}
                merge_dicts(main_config, inc_data)
        del main_config['Include']

    return main_config


def config_hosts(config):
    """Returns the hosts where the DAQ processes of a run config run."""
    hosts = []
    for item in config.get('DAQ', []):
        ip = str(item.get('IP', ''))
        if ip and ip not in hosts:
            hosts.append(ip)
    return hosts


# Runs on a DAQ host through "ssh host bash -s -- <grace> <term_wait>".
# Every process of this user named exactly tcb, daq or merger is removed.
# Output lines: "TERM|KILL|LEFT <pid> <cmdline>". Exit code 0 = clean, 3 = left.
_DAQ_CLEANUP_SCRIPT = r'''
grace=$1
term_wait=$2

find_pids() {
    pgrep -u "$(id -u)" -x 'tcb|daq|merger'
}

wait_gone() {
    i=0
    while [ "$i" -lt "$1" ]; do
        [ -z "$(find_pids)" ] && return 0
        sleep 1
        i=$((i + 1))
    done
    [ -z "$(find_pids)" ]
}

report() {
    for pid in $2; do
        echo "$1 $pid $(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null)"
    done
}

[ -z "$(find_pids)" ] && exit 0
wait_gone "$grace" && exit 0

pids=$(find_pids)
report TERM "$pids"
kill -TERM $pids 2>/dev/null
wait_gone "$term_wait" && exit 0

pids=$(find_pids)
report KILL "$pids"
kill -KILL $pids 2>/dev/null
wait_gone 2 && exit 0

report LEFT "$(find_pids)"
exit 3
'''


def cleanup_daq_procs(host, grace_s=0, term_wait_s=5):
    """
    Removes leftover tcb/daq/merger processes on host.
    They get grace_s seconds to exit on their own, then SIGTERM, then SIGKILL.
    Returns a tuple: (clean: bool, output_lines: list of str)
    """
    cmd = ['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=5', host,
           'bash', '-s', '--', str(int(grace_s)), str(int(term_wait_s))]
    try:
        proc = subprocess.run(cmd, input=_DAQ_CLEANUP_SCRIPT, capture_output=True,
                              text=True, timeout=grace_s + term_wait_s + 30)
    except subprocess.TimeoutExpired:
        return False, ['ssh timed out']

    lines = [line for line in proc.stdout.splitlines() if line]
    if proc.returncode == 0:
        return True, lines
    if proc.returncode != 3:
        lines.append(proc.stderr.strip() or 'exit code %d' % proc.returncode)
    return False, lines


def cleanup_daq_hosts(hosts, grace_s=0):
    """
    Runs cleanup_daq_procs on each host and logs what was killed.
    Returns the hosts where processes are left or that could not be checked.
    """
    failed = []
    for host in hosts:
        clean, lines = cleanup_daq_procs(host, grace_s)
        for line in lines:
            if clean or line.split(' ', 1)[0] in ('TERM', 'KILL'):
                log.warning("Leftover DAQ process on %s: %s", host, line)
            else:
                log.error("DAQ process cleanup on %s: %s", host, line)
        if not clean:
            failed.append(host)
    return failed


def HMSFormatter(value):
    """
    Formats seconds into HH:MM:SS.
    """
    h = value // 3600
    m = (value - h * 3600) // 60
    s = value % 60
    return "%02d:%02d:%02d" % (h, m, s)
