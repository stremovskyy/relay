"""Local failure drills for the disposable Compose demos. No Docker socket in workers."""
import os
import random
import re
import signal
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

from cluster import compose

WORKERS = {
    'quickstart': ('square', 'sum'),
    'genesis': ('tree', 'gravity'),
    'prism': ('camera', 'trace', 'mirror', 'vector', 'scalar', 'film'),
    'virtualcpu': ('and', 'or', 'xor', 'not', 'nand', 'nor', 'xnor', 'mux', 'shift', 'reg'),
}
SIGNALS = {'error': 'USR1', 'crash': 'USR2'}
FAULTS = (*SIGNALS, 'delay', 'network')
project = os.getenv('COMPOSE_PROJECT_NAME', '')
checking = os.getenv('CHAOS') == 'check'


def workers():
    match = re.fullmatch(r'relay-(quickstart|genesis|prism|virtualcpu)-[0-9]+', project)
    if not match or os.getenv('RELAY_DEMO_CHAOS') != '1':
        raise ValueError('Use CHAOS=1 with a demo launcher')
    return WORKERS[match[1]]


def docker(*args):
    return subprocess.check_output(['docker', *args], text=True, timeout=20,
                                   stderr=subprocess.STDOUT).strip()


@contextmanager
def inject(role, kind):
    if role not in workers() or kind not in FAULTS:
        raise ValueError(f'Invalid demo fault: {role} {kind}')
    active = compose('ps', '--status', 'running', '-q', role).splitlines()
    if not active:
        raise RuntimeError(f'No running {role} workers')
    worker = random.choice(active)
    label = f'[chaos] {role}/{worker[:12]}'
    if kind in SIGNALS:
        docker('kill', '--signal', SIGNALS[kind], worker)
        print(label, kind, 'armed for the next attempt', flush=True)
        yield worker
        return

    if kind == 'delay':
        docker('pause', worker)
        restore = ('unpause', worker)
    else:
        network = project + '_default'
        docker('network', 'disconnect', network, worker)
        restore = ('network', 'connect', '--alias', role, network, worker)
    try:
        print(label, kind, 'started', flush=True)
        yield worker
    finally:
        docker(*restore)
        print(label, kind, 'restored', flush=True)


def restart_crashed():
    # Docker can treat a signalled container as manually stopped. Only
    # restart the demo workers that exited with the injected crash code.
    for worker in docker('ps', '-aq', '--filter', 'exited=70', '--filter',
                         'label=com.docker.compose.project=' + project).splitlines():
        role = docker('inspect', '--format', '{{index .Config.Labels "com.docker.compose.service"}}', worker)
        if role in workers():
            docker('start', worker)
            print(f'[chaos] {role}/{worker} restarted', flush=True)


def run():
    roles = workers()
    target = os.getenv('CHAOS_SERVICE')
    if target:
        if target not in roles:
            raise ValueError('CHAOS_SERVICE must be one of ' + ', '.join(roles))
        roles = (target,)
    if '--validate' in sys.argv:
        return
    mode = os.environ['CHAOS']
    kinds = FAULTS if mode in ('1', 'random') else (mode,)
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    print('[chaos] enabled for', ', '.join(roles), flush=True)
    next_fault = time.monotonic() + 8
    while not stop.wait(1):
        try:
            restart_crashed()
            if time.monotonic() < next_fault:
                continue
            next_fault = time.monotonic() + random.uniform(10, 19)
            with inject(random.choice(roles), random.choice(kinds)):
                stop.wait(random.uniform(2, 4))
        except (RuntimeError, subprocess.SubprocessError) as exc:
            # Scaling can remove the selected container at any point.
            print('[chaos]', exc, flush=True)


def wait_queued(role, pending):
    # A slow request alone is not evidence that it reached the isolated worker.
    namespace = {'sum': 'math', 'tree': 'genesis', 'camera': 'prism', 'xor': 'virtualcpu'}[role]
    queue = f'asynq:{{relay.{len(namespace)}.{namespace}.{role}}}:pending'
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if pending.done():
            pending.result()
            raise AssertionError(f'{role} completed while unavailable')
        if int(compose('exec', '-T', 'redis', 'redis-cli', 'LLEN', queue)) > 0:
            print(f'[chaos] work queued for {role}', flush=True)
            return
        time.sleep(.15)
    raise TimeoutError(f'No work reached {role}')


def verify(role, calculate):
    """Exercise one mandatory dependency with exactly one replica, one fault at a time."""
    with ThreadPoolExecutor(max_workers=1) as pool:
        for kind in FAULTS:
            started = time.monotonic()
            with inject(role, kind) as worker:
                pending = pool.submit(calculate, kind)
                if kind == 'crash':
                    while not pending.done():
                        restart_crashed()
                        time.sleep(.5)
                elif kind not in SIGNALS:
                    wait_queued(role, pending)
                    time.sleep(2)
                    assert not pending.done(), (role, kind)
            pending.result()
            if kind in SIGNALS:
                log = docker('logs', '--tail', '200', worker)
                match = re.search(r'chaos ' + kind + r' run=(\S+) attempt=1', log)
                assert match and 'chaos retry run=' + match[1] + ' attempt=2' in log, (role, kind)
            print(f'[chaos] {role} recovered after {kind} in {time.monotonic()-started:.2f}s', flush=True)


if __name__ == '__main__':
    run()
