"""Bouw een Replica-app met de gepinde SDK en draai een Hop-job in QEMU."""
import functools
import http.server
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import threading
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
TARGET = 'aarch64-unknown-none-softfloat'


class Quiet(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *_):
        pass


def build(package):
    env = os.environ.copy()
    if Path('/opt/homebrew/opt/llvm/bin/clang').exists():
        env.setdefault('SQLITE_CC', '/opt/homebrew/opt/llvm/bin/clang')
        env.setdefault('SQLITE_AR', '/opt/homebrew/opt/llvm/bin/llvm-ar')
    subprocess.run(['cargo', 'build', '--locked', '--release', '--target', TARGET,
                    '-p', package], cwd=ROOT, env=env, check=True)
    binary = ROOT / 'target' / TARGET / 'release' / package
    meta = json.loads(subprocess.check_output(
        ['cargo', 'metadata', '--locked', '--format-version', '1'], cwd=ROOT))
    sdk = Path(next(p['manifest_path'] for p in meta['packages']
                    if p['name'] == 'applib')).parent.parent
    return sdk, binary


def run_job(package, job, log, passed, failure, timeout, disk_mib=None):
    sdk, binary = build(package)
    env = dict(os.environ, APP='hop')
    env.setdefault('HOP_DIR', str(ROOT.parent / 'hop/hop'))
    if disk_mib:
        env.setdefault('DISK_MIB', str(disk_mib))
    for key in ('ROLE', 'APPENV', 'ARTIFACT', 'WEBPORT', 'GUI'):
        env.pop(key, None)
    held = []
    for name in ('SYSPORT', 'AGENTPORT', 'LEADERPORT'):
        sock = socket.socket()
        sock.bind(('127.0.0.1', 0))
        env[name] = str(sock.getsockname()[1])
        held.append(sock)
    log.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=package + '-') as tmp:
        tmp = Path(tmp)
        env['DISK'] = str(tmp / 'disk.img')
        artifacts = tmp / 'artifacts'
        artifacts.mkdir()
        sysroot = subprocess.check_output(['rustc', '--print', 'sysroot'], cwd=ROOT, text=True).strip()
        objcopy = next(Path(sysroot).glob('lib/rustlib/*/bin/rust-objcopy'))
        subprocess.run([str(objcopy), '--strip-debug', str(binary), str(artifacts / 'app.elf')], check=True)
        server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), functools.partial(Quiet, directory=str(artifacts)))
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        job['artifacts'] = [{'url': f'http://10.0.2.2:{server.server_port}/app.elf'}]
        for sock in held:
            sock.close()
        with log.open('w') as stream:
            p = subprocess.Popen(['sh', str(sdk / 'image/qemu-run.sh')], cwd=sdk, env=env,
                                 stdin=subprocess.DEVNULL, stdout=stream, stderr=subprocess.STDOUT,
                                 start_new_session=True)
            posted = False
            done = False
            try:
                end = time.monotonic() + timeout
                while time.monotonic() < end:
                    data = log.read_text(errors='replace')
                    if any(x in data for x in (
                            failure, 'HOPOS_FATAL', 'HOPOS_SLOT_FAULT', 'HOPOS_PANIC',
                            'HOPOS_EXCEPTION', 'HOPOS_APP_PANIC')):
                        break
                    if not posted and 'HOP_LEADER' in data and 'HOP_UP' in data:
                        req = urllib.request.Request(f"http://127.0.0.1:{env['LEADERPORT']}/v1/jobs",
                                                     data=json.dumps(job).encode(),
                                                     headers={'Content-Type': 'application/json'}, method='POST')
                        with urllib.request.urlopen(req, timeout=15) as response:
                            if response.status not in (200, 201, 202):
                                raise SystemExit('FAIL: jobspec geweigerd')
                        posted = True
                    if posted and passed(data):
                        done = True
                        break
                    if p.poll() is not None:
                        break
                    time.sleep(0.2)
            finally:
                if p.poll() is None:
                    os.killpg(p.pid, signal.SIGKILL)
                p.wait(timeout=5)
                server.shutdown()
                server.server_close()
    if not done:
        raise SystemExit(f'FAIL: {package}, zie {log}')
    return data
