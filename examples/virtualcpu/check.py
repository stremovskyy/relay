"""Run against the disposable stack created by ./run.sh --check."""
import concurrent.futures
import json
import subprocess
import sys
import time
from pathlib import Path
from urllib.request import urlopen

host = sys.argv[1]


def compose(*args):
    return subprocess.check_output(
        ['docker', 'compose', '--progress', 'quiet', *args],
        text=True, timeout=60,
    ).strip()


def get(path):
    with urlopen(host + path, timeout=10) as response:
        return json.load(response)


def execute(level, program, expected):
    body = json.dumps(dict(Level=level, Program=program, ID='check')).encode()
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
                runs[run] = sum(batch['Workers'].values())
                count += runs[run]
                workers.setdefault(gate, set()).update(batch['Workers'])
            assert count == event['Count']
    assert event['Type'] == 'done' and event['Result'] == expected, event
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
    finally:
        compose('start', 'xor')
    runs, workers, steps = pending.result()

assert steps[2]['R3'] == '25' and steps[3]['R4'] == '144' and steps[-1]['R0'] == '169'
assert len(workers) == 10 and sum(runs.values()) >= 2000
for gate, ids in workers.items():
    active = compose('ps', '-q', gate.lower()).splitlines()
    assert ids == {container[:12] for container in active}, (gate, ids, active)
for run, bits in runs.items():
    status = get('/api/runs/' + run)
    assert status['state'] == 'SUCCEEDED' and status['items_completed'] == bits == status['items_total']

# A replay reopens the exact same workflows. Change the program to prove
# that both the computation and the workflow keys follow the input.
assert execute(9, source, '169') == (runs, workers, steps)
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
_, _, trace = execute(10, Path('programs/sum.s').read_text(), '169')
assert [row['x7'] for row in trace if row['PC'] == '20'] == ['25', '144']
execute(10, '02a00513\n00100073', '42')

for bad in ('invalid_op a0, x0', 'call MissingLabel', '.text\n.space 516',
            '.data\n.space 516\n.text\nebreak'):
    body = json.dumps(dict(Level=10, Program=bad)).encode()
    with urlopen(host + '/api/run', body, timeout=10) as response:
        error = json.load(response)
        assert error['Type'] == 'error' and error['Count'] == 0 and 'assembly failed' in error['Result'], error
print('Passed all 13 levels, queue recovery, journal counts, replay and RV32IM assembly.')
