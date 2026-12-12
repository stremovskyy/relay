#!/usr/bin/env python3
"""Run from the disposable Compose project created by make check-distributed."""
import json
import os
import subprocess
import time
from http.client import HTTPConnection

import chaos


def compose(*args):
    return subprocess.check_output(['docker', 'compose', '--progress', 'quiet', *args],
                                   text=True, timeout=30).strip()


def request(host, path, expected, numbers=None, key='calculation-1'):
    conn = HTTPConnection(host, timeout=5)
    try:
        if numbers is None:
            conn.request('GET', path)
        else:
            conn.request('POST', path, json.dumps(numbers),
                         {'Idempotency-Key': key, 'Content-Type': 'application/json'})
        resp = conn.getresponse()
        data = resp.read()
        if resp.status != expected:
            raise RuntimeError(f'{host}{path}: expected {expected}, got {resp.status} {data!r}')
        if expected < 400:
            body = json.loads(data)
            if numbers is not None and resp.getheader('Location') != '/runs/' + body['id']:
                raise RuntimeError('incorrect Location')
            return body
    finally:
        conn.close()


def wait_for(description, ready):
    deadline = time.monotonic() + (70 if chaos.checking else 30)
    while time.monotonic() < deadline:
        if ready():
            return
        time.sleep(0.2)
    raise RuntimeError(f'timed out waiting for {description}')


def online(host):
    try:
        request(host, '/runs/' + '0' * 64, 404)
        return True
    except (ConnectionError, TimeoutError):
        return False


def check():
    a, b = (compose('port', service, '8080') for service in ('caller-a', 'caller-b'))
    wait_for('both callers', lambda: online(a) and online(b))

    if chaos.checking:
        def calculate(key):
            run = request(a, '/runs', 202, [5, 12], key)
            path = '/runs/' + run['id']
            wait_for('original sum', lambda: request(b, path, 200).get('result') == 169)
            assert request(b, '/runs', 202, [5, 12], key) == run
            assert request(a, path, 200)['state'] == 'SUCCEEDED'
        chaos.verify('sum', calculate)
        return

    # Keep the final operation queued until both squares are durable.
    compose('stop', 'sum')
    submission = request(a, '/runs', 202, [5, 12])
    path = '/runs/' + submission['id']
    progress = {**submission, 'items_total': 2, 'items_completed': 2}
    wait_for('two committed squares', lambda: request(b, path, 200) == {**progress, 'state': 'RUNNING'})

    compose('kill', '-s', 'SIGKILL', 'caller-a')
    if compose('ps', '--status', 'running', '-q', 'caller-a'):
        raise RuntimeError('caller A is still running')
    compose('start', 'sum')
    # No second POST until B has independently finished A's original run.
    expected = {**progress, 'state': 'SUCCEEDED', 'result': 169}
    wait_for('caller B to finish', lambda: request(b, path, 200) == expected)
    print(f'Caller B completed {path} with 169 after SIGKILL on A')

    if request(b, '/runs', 202, [5, 12]) != submission:
        raise RuntimeError('replay created another run')
    request(b, '/runs', 409, [12, 5])
    compose('start', 'caller-a')
    a = compose('port', 'caller-a', '8080')
    wait_for('caller A to restart', lambda: online(a))
    if request(a, path, 200) != expected:
        raise RuntimeError('restarted caller A lost the result')

    logs = compose('logs', '--no-color', 'square', 'sum')
    for line in ('5 squared = 25', '12 squared = 144', 'Adding [25 144] = 169'):
        if logs.count(line) != 1:
            raise RuntimeError(f'expected one execution of {line!r}')
    print('Both callers agree. One run, two squares, one sum. Conflicting input returned 409.')


if __name__ == '__main__':
    if not os.environ.get('COMPOSE_PROJECT_NAME', '').startswith('relay-quickstart-'):
        raise SystemExit('Run make check-distributed in the repository root.')
    check()
