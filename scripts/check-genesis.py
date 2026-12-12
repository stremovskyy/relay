#!/usr/bin/env python3
"""Exercise the same local control plane as the browser on a fresh stack."""
import json
import threading
import time
from http.client import HTTPConnection

import chaos
from cluster import compose
from genesis import gateway


def request(path, data=None, expected=200, origin=None):
    conn = HTTPConnection(server.authority, timeout=50)
    try:
        if data is None:
            conn.request('GET', path)
        else:
            conn.request('POST', path, json.dumps(data), {
                'Origin': origin or 'http://' + server.authority,
                'Content-Type': 'application/json',
            })
        res = conn.getresponse()
        raw = res.read()
        if path == '/api/frame' and res.status == 503:
            raise ConnectionError('callers not ready')
        if res.status != expected:
            raise RuntimeError(f'{path}: {res.status} instead of {expected}: {raw[:120]!r}')
        if expected == 200:
            return json.loads(raw) if path.startswith('/api/') else raw
    finally:
        conn.close()


def wait_for(ready):
    deadline = time.monotonic() + 45
    frame = {'step': '?', 'target': '?'}
    while time.monotonic() < deadline:
        try:
            frame = request('/api/frame')
        except ConnectionError:
            time.sleep(0.2)
            continue
        if ready(frame):
            return frame
        time.sleep(0.15)
    raise RuntimeError(f"timed out at step {frame['step']} of {frame['target']}")


def check():
    for asset in ('/', '/app.js', '/scene.js', '/style.css', '/orbit.svg'):
        assert request(asset)
    initial = request('/api/cluster')
    assert len(initial['caller']) == len(initial['tree']) == 1 and len(initial['gravity']) == 2
    first = wait_for(lambda f: f['step'] == 1)
    assert len(first['positions']) == 1000 and len(first['workers']) == 8
    assert first['nodes'] > 1 and 0 < first['interactions'] < 1000 * 999
    assert set(first['workers']) <= set(initial['gravity'])
    if chaos.checking:
        def calculate(_):
            previous = request('/api/frame')['session']
            request('/api/reset', {'count': 1000, 'block': 128}, 204)
            frame = wait_for(lambda f: f['session'] != previous and f['step'] == 1)
            assert frame['positions'] == first['positions'] and len(frame['workers']) == 8
        chaos.verify('tree', calculate)
        return

    request('/api/scale', {'role': 'mysql', 'count': 2}, 400)
    request('/api/scale', {'role': 'gravity', 'count': 0}, 400)
    request('/api/scale', {'role': 'caller', 'count': 2}, 403, 'http://invalid.example')

    # Wait until BuildTree is committed and at least one gravity job is
    # queued. Restarting Redis now loses a tree that Relay will not replay.
    compose('stop', 'gravity')
    request('/api/step', {}, 204)
    queue = 'asynq:{relay.7.genesis.gravity}:pending'
    pending = wait_for(lambda f: f['started'] > 0 and
                       int(compose('exec', '-T', 'redis', 'redis-cli', 'LLEN', queue)) > 0)
    compose('kill', '-s', 'SIGKILL', 'caller')
    compose('restart', 'redis')
    assert compose('exec', '-T', 'redis', 'redis-cli', '--scan', '--pattern', 'genesis:tree:*') == ''
    compose('start', 'caller', 'gravity')
    server.cluster.expires = 0
    recovered = wait_for(lambda f: f['step'] == 2)
    assert recovered['session'] == pending['session'] and recovered['run'] != first['run']
    assert recovered['positions'] != first['positions']

    request('/api/run', {}, 204)
    for role, count in [('tree', 2), ('gravity', 6), ('gravity', 8), ('caller', 2), ('tree', 1), ('gravity', 1), ('caller', 1)]:
        instances = request('/api/scale', {'role': role, 'count': count})
        assert len(instances[role]) == count
        now = request('/api/frame')
        following = wait_for(lambda f: f['step'] > now['step'])
        if role == 'gravity' and count > 1:
            # A provider must leave siblings available to other replicas.
            shared = wait_for(lambda f: f['step'] > following['step'] and
                              len(set(f['workers'])) > 1)
            assert len(shared['workers']) == 8 and set(shared['workers']) <= set(instances[role])
        assert following['session'] == first['session']
        print(f"{role} × {count}, reached step {following['step']}", flush=True)
    request('/api/pause', {}, 204)
    wait_for(lambda f: not f['started'] and f['step'] >= f['target'])

    request('/api/reset', {'count': 1000, 'block': 32}, 204)
    repeated = wait_for(lambda f: f['step'] == 1)
    assert repeated['interactions'] == first['interactions'] and repeated['nodes'] == first['nodes']
    assert repeated['session'] != first['session']
    assert len(repeated['workers']) == 32 and repeated['positions'] == first['positions']
    request('/api/step', {}, 204)
    assert wait_for(lambda f: f['step'] == 2)['positions'] == recovered['positions']
    request('/api/reset', {'count': 0, 'block': 1}, 400)
    request('/api/reset', {'count': 100, 'block': 101}, 400)
    request('/api/reset', {'count': 100, 'block': 0}, 400)
    request('/api/reset', {'count': 1000, 'block': 1000}, 204)
    bulk = wait_for(lambda f: f['step'] == 1)
    assert len(bulk['workers']) == 1 and bulk['positions'] == first['positions']
    unchanged = request('/api/frame?seen=' + bulk['session'] + '/1')
    assert 'positions' not in unchanged and unchanged['step'] == 1

    # A 257th job starts a new workflow against the original tree.
    request('/api/reset', {'count': 257, 'block': 1}, 204)
    paged = wait_for(lambda f: f['step'] == 1)
    assert len(paged['workers']) == 257 and paged['completed'] == 0
    request('/api/reset', {'count': 257, 'block': 257}, 204)
    assert wait_for(lambda f: f['step'] == 1)['positions'] == paged['positions']

    request('/api/reset', {'count': 65536, 'block': 1024}, 204)
    large = wait_for(lambda f: f['step'] == 1)
    assert large['count'] == 65536 and len(large['positions']) == 16384
    assert len(large['workers']) == 64
    print('Genesis recovered the pending step and reproduced both frames after rescaling.')


if __name__ == '__main__':
    with gateway(0) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            check()
        finally:
            server.shutdown()
