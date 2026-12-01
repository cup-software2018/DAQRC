#!/usr/bin/env python3
# coding=utf-8
"""
Removes the tcb/daq/merger processes on the DAQ hosts of a run config.
Processes get SIGTERM first and SIGKILL if they are still alive after 5 s.

Usage:
  killrun.py <runnum>          hosts from <kRAWDATA_DIR>/CONFIG/<runnum>.yml
                               (read on kDAQSERVER_IP if not found here)
  killrun.py -c <config.yml>   hosts from a run config file (Include merged)
"""
import argparse
import logging
import os
import subprocess
import sys
import yaml
import onlconsts
import onlutils


def read_remote_config(path):
    """Reads a run config on the DAQ server."""
    proc = subprocess.run(
        ['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=5',
         onlconsts.kDAQSERVER_IP, 'cat', path],
        capture_output=True, text=True, timeout=30)
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr.strip() or
                           'exit code %d' % proc.returncode)
    return yaml.safe_load(proc.stdout) or {}


def main():
    parser = argparse.ArgumentParser(
        description='Remove the tcb/daq/merger processes of a run.')
    parser.add_argument('runnum', nargs='?', type=int, help='run number')
    parser.add_argument('-c', '--config', help='run config file')
    args = parser.parse_args()

    if (args.runnum is None) == (args.config is None):
        parser.error('give either <runnum> or -c <config.yml>')

    try:
        if args.config:
            config = onlutils.load_run_config(args.config)
            source = args.config
        else:
            source = '%s/CONFIG/%06d.yml' % (onlconsts.kRAWDATA_DIR, args.runnum)
            if os.path.exists(source):
                config = onlutils.load_run_config(source)
            elif getattr(onlconsts, 'kISREMOTEDAQ', True):
                config = read_remote_config(source)
                source = '%s:%s' % (onlconsts.kDAQSERVER_IP, source)
            else:
                print("Error: Configuration file not found -> %s" % source)
                return 1
    except Exception as e:
        print("Error: Failed to read config -> %s" % e)
        return 1

    hosts = onlutils.config_hosts(config)
    if not hosts:
        print("Error: No DAQ hosts in %s" % source)
        return 1

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter('[%(levelname)s] %(message)s'))
    onlutils.log.addHandler(handler)

    print("Config: %s" % source)
    print("Hosts : %s" % ', '.join(hosts))

    failed = onlutils.cleanup_daq_hosts(hosts)
    if failed:
        print("Processes left or not checked on: %s" % ', '.join(failed))
        return 1

    print("No tcb/daq/merger process is left on the DAQ hosts.")
    return 0


if __name__ == '__main__':
    sys.exit(main())
