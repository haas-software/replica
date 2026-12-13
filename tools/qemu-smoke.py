#!/usr/bin/env python3
"""Toets native SQLite in twee onafhankelijke HopOS-partities op één boot."""
import re

from qemu_job import ROOT, run_job


def passed(data):
    # Hop draait in slot 1. Twee meldingen uit hetzelfde app-slot tellen één keer.
    slots = set(re.findall(r'^slot (\d+): REPLICA_SQLITE_OK\b', data, re.MULTILINE))
    return len(slots - {'1'}) >= 2


def main():
    job = {'name': 'replica-smoke', 'driver': 'hop', 'count': 2,
           'memory_limit': 32 << 20, 'max_restarts': 0}
    log = ROOT / 'out/qemu-sqlite.log'
    text = run_job('replica-sqlite-smoke', job, log, passed, 'REPLICA_SQLITE_FAIL', 120)
    print('\n'.join(line for line in text.splitlines() if 'REPLICA_SQLITE_' in line))
    print(f'PASS: twee onafhankelijke HopOS-partities, log {log}')


if __name__ == '__main__':
    main()
