"""Run against the disposable stack created by ./run.sh --check."""
import concurrent.futures
import json
import subprocess
import sys
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import urlopen

import chaos

host = sys.argv[1]


def compose(*args):
    return subprocess.check_output(
        ['docker', 'compose', '--progress', 'quiet', *args],
        text=True, timeout=60,
    ).strip()


def get(path):
    with urlopen(host + path, timeout=10) as response:
        return json.load(response)


def scale(gate, replicas, expected=204):
    data = json.dumps(dict(Gate=gate, Replicas=replicas)).encode()
    try:
        with urlopen(host + '/api/scale', data, timeout=55) as response:
            assert response.status == expected
    except HTTPError as error:
        assert error.code == expected, error
        return
    active = {c[:12] for c in compose('ps', '-q', gate.lower()).splitlines()}
    assert len(active) == replicas
    assert active == {n['Worker'] for n in get('/api/cluster')
                      if n['Recent'] and n['Service'] == gate.lower()}
    return active


def execute(level, program, expected, replay=False, key='check'):
    body = json.dumps(dict(Level=level, Program=program, ID=key)).encode()
    runs, workers, trace = {}, {}, []
    count = 0
    with urlopen(host + '/api/run', body, timeout=180) as response:
        for line in response:
            event = json.loads(line)
            assert event['Type'] != 'error', event
            if event['Type'] == 'step':
                trace.append(event['Values'])
            for batch in event.get('Batches', []):
                run, gate = batch['Run'], batch['Gate']
                assert run not in runs
                assert batch['Reopened'] == replay, batch
                assert batch['SampleWorker'] in batch['Workers'] and batch['ElapsedMicros'] > 0
                runs[run] = sum(batch['Workers'].values())
                count += runs[run]
                for worker, bits in batch['Workers'].items():
                    group = workers.setdefault(gate, {})
                    group[worker] = group.get(worker, 0) + bits
            assert count == event['Count']
    assert event.get('ElapsedMicros', 0) > 0, event
    assert event['Type'] == 'done' and event['Result'] == expected, event
    if program == levels[level-1]['Program']:
        preview = levels[level-1]['Preview']
        assert preview['Goal'] and preview['Expected'] == expected
        assert preview['Gates'] == count and preview['Workflows'] == len(runs), preview
    print(f"{level:02d}  {levels[level-1]['Name']:<22} {count:>6} gates  "
          f"{len(runs):>4} workflows  result {expected}", flush=True)
    return runs, workers, trace


for attempt in range(50):
    try:
        levels = get('/api/levels')
        break
    except OSError:
        if attempt == 49:
            raise
        time.sleep(.2)

assert len(levels) == 13
if chaos.checking:
    def calculate(key):
        runs, workers, trace = execute(9, levels[8]['Program'], '169', key=key)
        assert len(workers) == 10 and sum(runs.values()) >= 2000
        assert trace[-1]['R0'] == '169'

    chaos.verify('xor', calculate)
    sys.exit(0)

# No XOR worker means the first depth cannot complete. Watch the broker
# receive the command before restarting that service.
compose('stop', 'xor')
with concurrent.futures.ThreadPoolExecutor() as pool:
    source = levels[8]['Program']
    pending = pool.submit(execute, 9, source, '169')
    try:
        queue = 'asynq:{relay.10.virtualcpu.xor}:pending'
        for _ in range(40):
            if int(compose('exec', '-T', 'redis', 'redis-cli', 'LLEN', queue)):
                break
            time.sleep(.2)
        else:
            raise RuntimeError('no pending XOR command in Redis')
        assert not pending.done()
        scale('AND', 2, 409)
    finally:
        compose('start', 'xor')
    runs, workers, steps = pending.result()

assert steps[2]['R3'] == '25' and steps[3]['R4'] == '144' and steps[-1]['R0'] == '169'
assert len(workers) == 10 and sum(runs.values()) >= 2000
for gate, ids in workers.items():
    active = compose('ps', '-q', gate.lower()).splitlines()
    assert set(ids) == {container[:12] for container in active}, (gate, ids, active)
for run, bits in runs.items():
    status = get('/api/runs/' + run)
    assert status['state'] == 'SUCCEEDED' and status['items_completed'] == bits == status['items_total']


def reports(minimum):
    for _ in range(40):
        nodes = get('/api/cluster')
        if sum(n['Attempts'] - n['Retries'] for n in nodes) >= minimum and len(nodes) == 11 and all(n['Recent'] for n in nodes):
            return nodes
        time.sleep(.2)
    raise AssertionError(nodes)


before = reports(sum(runs.values()))
for n in before:
    assert n['Published'] > 0 and n['Bytes'] > n['Published'], n
    if n['Service'] == 'cpu':
        assert n['Attempts'] == 0
    else:
        assert n['Attempts'] - n['Retries'] == workers[n['Service'].upper()][n['Worker']]
assert sum(n['Attempts'] - n['Retries'] for n in before) == sum(runs.values()), before
assert execute(9, source, '169', replay=True) == (runs, workers, steps)
time.sleep(1)
assert sum(n['Attempts'] for n in get('/api/cluster')) == sum(n['Attempts'] for n in before)
print('Replayed all workflows with no new handler attempts.', flush=True)
# Compare fresh workflows on the same input with a second AND worker.
for gate, size in [('CPU', 2), ('NOT', 0), ('AND', 5)]:
    scale(gate, size, 400)
active = scale('AND', 2)
scaled, split, repeated = execute(9, source, '169', key='scaled')
assert repeated == steps and not runs.keys() & scaled.keys()
assert list(scaled.values()) == list(runs.values())
assert set(split['AND']) == active
assert sum(split['AND'].values()) == sum(workers['AND'].values())
scale('AND', 1)
nodes = get('/api/cluster')
assert sum(n['Attempts'] - n['Retries'] for n in nodes) == 2 * sum(runs.values())
print('Scaled AND up and down. Same program, output and bit count.', split['AND'], flush=True)
other, _, _ = execute(9, source.replace('R1 5', 'R1 3').replace('R2 12', 'R2 4'), '25')
assert not runs.keys() & other.keys()
for level, result in enumerate(['0', '1', '169', '0', '169', '13', '169', '169',
                                '169', '169', '169', '169', '169'], 1):
    if level != 9:
        execute(level, levels[level-1]['Program'], result)
# Text programs pass through GNU as and ld. Check the entry address when
# a subroutine precedes _start and verify both paths through a backward branch.
_, _, trace = execute(10, '''
.globl _start
inc:
    addi a0, a0, 1
    ret
_start:
    li a0, 41
    call inc
    ebreak
''', '42')
assert trace[0]['PC'] == '12' and trace[0]['x10'] == '41'
_, _, trace = execute(10, Path('machine/programs/sum.s').read_text(), '169')
assert [row['x7'] for row in trace if row['PC'] == '20'] == ['25', '144']
execute(10, '02a00513\n00100073', '42')

for bad in ('invalid_op a0, x0', 'call MissingLabel', '.text\n.space 516',
            '.data\n.space 516\n.text\nebreak'):
    body = json.dumps(dict(Level=10, Program=bad)).encode()
    with urlopen(host + '/api/run', body, timeout=10) as response:
        error = json.load(response)
        assert error['Type'] == 'error' and error['Count'] == 0 and 'assembly failed' in error['Result'], error
print('Passed all 13 levels, queue recovery, journal counts, replay, scaling and RV32IM assembly.')
