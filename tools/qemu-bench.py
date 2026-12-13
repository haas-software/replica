#!/usr/bin/env python3
"""De meetkern van SQLite op HopOS/QEMU: één boot, een grote schijf, één job met
een eigen volume, en de REPLICA_BENCH_*-regels als uitkomst (out/bench/boot.log).

Zoals tools/qemu-persist.py komt alles van de gepinde SDK-tag; Hop uit $HOP_DIR.
REPLICA_BENCH_MIB kiest de datamaat (standaard 64 op QEMU), DISK_MIB de schijf
(standaard 1024). QEMU-getallen zijn relatief; het ijzer doet dezelfde app.
"""
import json
import os

from qemu_job import ROOT, run_job


def main():
    mib = int(os.environ.get('REPLICA_BENCH_MIB', '64'))
    job = json.loads((ROOT / 'apps/sqlite-bench/job.json').read_text())
    job['env']['REPLICA_BENCH_MIB'] = str(mib)
    log = ROOT / 'out/bench/boot.log'
    text = run_job('replica-sqlite-bench', job, log,
                   lambda data: 'REPLICA_BENCH_DONE' in data, 'REPLICA_BENCH_FAIL',
                   float(os.environ.get('BENCH_TIMEOUT', '3600')), disk_mib=1024)
    print('\n'.join(line.strip() for line in text.splitlines()
                    if 'REPLICA_BENCH_' in line or 'HOPOS_DISK_UP' in line))
    print(f'PASS: meetkern van {mib} MiB op QEMU, log {log}')


if __name__ == '__main__':
    main()
