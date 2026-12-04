#!/usr/bin/env python3
"""Compare pixels across tile sizes, nested arithmetic and caller replacement."""
import base64
import hashlib
import json
import subprocess
import threading
import time
from http.client import HTTPConnection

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
        assert 0 <= f['Issued']-f['Finished'] <= 10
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
    f, tiles = frame(number, lambda f: f['Finished'] == f['Total'])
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


def check():
    first, tiles = render(1)
    assert len({b['Worker'] for t in tiles.values() for b in t['Bands']}) > 1
    request('reset', {'Width': -1}, 400)
    request('scale', {'role': 'mysql', 'count': 3}, 400)
    request('reset', dict(Scene='afterglow', Mode='split', Width=960, Size=96,
                          Samples=4, Bounces=8, Deep=False), 204)
    fast, plain = render(2)
    assert fast == first and not any('Ray' in t for t in plain.values())
    request('scale', {'role': 'trace', 'count': 1})
    request('scale', {'role': 'caller', 'count': 2})
    request('reset', dict(Scene='afterglow', Mode='split', Width=960, Size=80,
                          Samples=4, Bounces=8, Deep=True), 204)
    frame(3, lambda f: f['Finished'] > 0)
    request('pause', {}, 204)
    paused, saved = frame(3, lambda f: f['Paused'] and f['Issued'] == f['Finished'])
    assert 0 < len(saved) < paused['Total']
    request('run', {}, 204)
    frame(3, lambda f: f['Issued'] > paused['Issued'])
    callers = compose('ps', '-q', 'caller').splitlines()
    assert len(callers) == 2
    subprocess.run(['docker', 'kill', callers[0]], check=True, timeout=20)
    second, recovered = render(3)
    assert first == second
    assert all(recovered[i] == tile for i, tile in saved.items())
    assert any('Ray' in t for t in recovered.values())
    pixel = dict(Frame=3, X=480, Y=270)
    probe = request('probe', pixel)
    assert probe == request('probe', pixel)
    start = (270*960+480)*5
    assert first[start:start+5] == base64.b64decode(probe['Pixels'])
    ray = probe['Ray']
    assert [s['Name'] for s in ray['Stages']] == ['dot', 'scale', 'subtract']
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
    print('Recovered identical pixels. Verified 10 runs and 12 scalar operations for the centre pixel.')


if __name__ == '__main__':
    with gateway(0) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            check()
        finally:
            server.shutdown()
