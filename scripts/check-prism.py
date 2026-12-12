#!/usr/bin/env python3
"""Compare pixels across tile sizes, nested arithmetic and caller replacement."""
import base64
import hashlib
import json
import subprocess
import threading
import time
from http.client import HTTPConnection

import chaos
from cluster import compose
from prism import gateway


def request(path, data=None, expected=200):
    conn = HTTPConnection(server.authority, timeout=50)
    try:
        if data is None:
            conn.request('GET', '/api/' + path)
        else:
            conn.request('POST', '/api/' + path, json.dumps(data), {
                'Origin': 'http://' + server.authority,
                'Content-Type': 'application/json',
            })
        response = conn.getresponse()
        raw = response.read()
        if response.status == 503 and path.startswith('frame'):
            raise ConnectionError('caller is restarting')
        if response.status == 202 and path == 'probe':
            return None
        assert response.status == expected, (path, response.status, raw[:150])
        if expected == 200:
            return json.loads(raw)
    finally:
        conn.close()


def frame(number, wait_for=lambda f: True):
    deadline = time.monotonic() + 160
    tiles = {}
    while time.monotonic() < deadline:
        try:
            f = request(f'frame?frame={number}&after={len(tiles)}')
        except ConnectionError:
            time.sleep(.25)
            continue
        assert f['Frame'] == number and not f['Problem'], (f['Frame'], f['Problem'])
        assert 0 <= f['Issued']-f['Finished'] <= f['Window']
        for tile in f['Tiles'] or []:
            assert tile['Frame'] == number and tile['Ordinal'] == len(tiles)+1
            assert tile['Index'] not in tiles
            tiles[tile['Index']] = tile
        if wait_for(f) and len(tiles) == f['Finished']:
            return f, tiles
        if len(tiles) == f['Finished']:
            time.sleep(.15)
    raise RuntimeError(f'timeout on frame {number} at {len(tiles)} tiles')


def render(number):
    f, tiles = frame(number, lambda f: f['Stopped'] or f['Finished'] == f['Total'])
    assert not f['Stopped'], f'frame {number} exceeded its time budget'
    size, width = f['Size'], f['Width']
    height = width*9//16
    columns = (width+size-1)//size
    pixels = bytearray(width*height*5)
    for index, tile in tiles.items():
        x, y = index % columns * size, index // columns * size
        row = min(width-x, size)*5
        data = base64.b64decode(tile['Pixels'], validate=True)
        assert len(data) == row*min(height-y, size)
        for j in range(min(height-y, size)):
            offset = ((y+j)*width+x)*5
            pixels[offset:offset+row] = data[row*j:row*(j+1)]
    print(number, len(tiles), 'tiles', f['Updated']-f['Started'], 'ms', hashlib.sha256(pixels).hexdigest())
    return pixels, tiles


def reset(level='bands', **options):
    settings = dict(Scene='afterglow', Mode='split', Level=level, Width=16, Size=8,
                    Samples=1, Bounces=3, Packet=128, Window=6, Seconds=150)
    request('reset', {**settings, **options}, 204)


def activity(number, ready):
    end = time.monotonic() + 12
    while time.monotonic() < end:
        f = request(f'frame?live=1&frame={number}')
        assert f['Frame'] == number
        if f['Live'] and ready(f):
            return f
        time.sleep(.1)
    raise RuntimeError(f'no activity for frame {number}')


def check():
    first, tiles = render(1)
    if chaos.checking:
        reset()
        reference, _ = render(2)

        def calculate(kind):
            reset()
            pixels, _ = render(3 + chaos.FAULTS.index(kind))
            assert pixels == reference
        chaos.verify('camera', calculate)
        return

    assert len({b['Worker'] for t in tiles.values() for b in t['Bands']}) > 1
    request('reset', {'Width': -1}, 400)
    request('scale', {'role': 'mysql', 'count': 3}, 400)
    request('scale', {'role': 'trace', 'count': 1})
    request('scale', {'role': 'caller', 'count': 2})
    reset(Width=960, Size=80, Samples=4, Bounces=8)
    frame(2, lambda f: f['Finished'] > 0)
    request('pause', {}, 204)
    paused, saved = frame(2, lambda f: f['Paused'] and f['Issued'] == f['Finished'])
    assert 0 < len(saved) < paused['Total']
    request('run', {}, 204)
    frame(2, lambda f: f['Issued'] > paused['Issued'])
    callers = compose('ps', '-q', 'caller').splitlines()
    assert len(callers) == 2
    subprocess.run(['docker', 'kill', callers[0]], check=True, timeout=20)
    second, recovered = render(2)
    assert first == second
    assert all(recovered[i] == tile for i, tile in saved.items())

    request('scale', {'role': 'trace', 'count': 3})
    request('scale', {'role': 'scalar', 'count': 2})
    reset()
    reference, _ = render(3)
    for number, level in enumerate(('mirror', 'vector', 'scalar'), 4):
        reset(level)
        pixels, tiles = render(number)
        assert pixels == reference
        for tile in tiles.values():
            for b in tile['Bands']:
                assert b['Units'] == b['Rays'] > 0
                assert b['VectorCalls'] == (0 if level == 'mirror' else 3*b['Packets'])
                count = 9*b['Units'] + 12*b['Reflections']
                assert b['Scalars'] == (count if level == 'scalar' else 0)

    roles = request('cluster')
    live = activity(6, lambda f: {r['Role'] for r in f['Live'].values()} == set(roles)
                    and all(r['Active'] == 0 for r in f['Live'].values()))['Live']
    for worker, data in live.items():
        assert worker in roles[data['Role']]
        assert not data.get('Waiting') and not data.get('Runs')
        assert 0 <= data['WaitMicros'] <= data['BusyMicros']
        if data['Role'] in ('camera', 'mirror', 'vector'):
            assert data['Waits'] > 0 and data['WaitMicros'] > 0
        history = base64.b64decode(data['History'], validate=True)
        assert len(history) == 100 and 0 < max(history) <= data['Peak'] <= data['Calls']
    scalars = [v for v in live.values() if v['Role'] == 'scalar']
    assert len(scalars) == 2 and all(v['Number']['Op'] in v['Items'] for v in scalars)
    assert set().union(*(v['Items'] for v in scalars)) == {'+', '-', '*', '/', 'sqrt'}
    assert sum(sum(v['Items'].values()) for v in scalars) >= sum(
        b['Scalars'] for t in tiles.values() for b in t['Bands'])

    pixel = dict(Frame=6, X=8, Y=4)
    probe = None
    for _ in range(20):
        probe = request('probe', pixel)
        if probe:
            break
    assert probe and probe == request('probe', pixel)
    start = (4*16+8)*5
    assert reference[start:start+5] == base64.b64decode(probe['Pixels'])
    ray = probe['Ray']
    assert [s['Name'] for s in ray['Stages']] == ['dot', 'factor', 'apply']
    runs = {probe['Run'], probe['Exposure'], ray['MirrorRun'], ray['VectorRun']}
    count = 0
    for stage in ray['Stages']:
        for batch in stage['Batches']:
            runs.add(batch['Run'])
            for n in batch['Results']:
                a, b = n['A'], n['B']
                assert n['Worker'] and n['Value'] == {'+': a+b, '-': a-b, '*': a*b}[n['Op']]
                count += 1
    assert len(runs) == 10 and count == 12
    assert ray['Out'] == [v-ray['Factor']*n for v, n in zip(ray['Incident'], ray['Normal'])]
    reset('scalar', Width=4, Size=2, Packet=1, Window=2, Bounces=2)
    _, tiny = render(7)
    for tile in tiny.values():
        for b in tile['Bands']:
            assert b['ScalarCalls'] == b['Scalars'] > 0 and b['Units'] == b['Rays']

    reset('scalar', Packet=1, Window=1, Samples=4)
    early = activity(8, lambda f: f['PendingPackets'] > 0 and any(
        r['Role'] == 'scalar' and r.get('Number') for r in f['Live'].values()))
    assert early['Finished'] == 0 and any(r['Active'] for r in early['Live'].values())
    def linked(f):
        live = f['Live'].values()
        children = {run for row in live if row['Role'] == 'trace' for run in row.get('Runs', {})}
        return f['Queues'] and 'scalar' in f['Queues'] and any(
            key.split('/')[0] in children for row in live if row['Role'] == 'camera'
            for key in row.get('Waiting', {}))

    linked_frame = activity(8, linked)
    assert linked_frame['Queues']['scalar']['Pending'] >= 0
    request('stop', {'Frame': 8}, 204)
    stopped, _ = frame(8, lambda f: f['Stopped'])
    reset('mirror', Packet=1, Window=1, Samples=8, Seconds=1)
    request('stop', {'Frame': 8}, 204)
    expired, _ = frame(9, lambda f: f['Stopped'])
    assert stopped['Issued'] == 1 and expired['Issued'] <= 1
    assert expired['Updated'] >= expired['Until']
    reset()
    assert render(10)[0] == reference
    clean = activity(10, lambda f: any(v['Role'] == 'film' for v in f['Live'].values()))
    assert all(v['Role'] in ('caller', 'camera', 'trace', 'film') for v in clean['Live'].values())
    images = set()
    previous = 0
    for number, scene in enumerate(('eclipse', 'aurora', 'helix', 'orrery', 'bloom'), 11):
        reset(Scene=scene)
        pixels, tiles = render(number)
        images.add(bytes(pixels))
        saved, _ = frame(number)
        assert saved['Slots']['trace'] == 4 and saved['Slots']['scalar'] == 3
        tests = 0
        for tile in tiles.values():
            for band in tile['Bands']:
                assert band['StartedMicros'] > 0 and band['Micros'] > 0
                tests += band['Tests']
        assert tests > previous
        previous = tests
    assert len(images) == 5
    print('Verified recovery, all ray levels, scalar calls, Stop, timeout, five scenes and Trace timings.')


if __name__ == '__main__':
    with gateway(0) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            check()
        finally:
            server.shutdown()
