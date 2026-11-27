import {refresh, replicas} from './cluster.js';

const $ = id => document.getElementById(id);
export function duration(micros) {
  return micros < 1000000 ? (micros / 1000).toFixed(1) + ' ms' : (micros / 1e6).toFixed(3) + ' s';
}

export function ready() {
  return replicas.size === 10 && [...replicas.values()].every(ids => ids.length);
}

// Compare the same program on the same cluster, except for the chosen gate.
// Any change of worker identity during a series invalidates that series.
async function configuration() {
  await refresh();
  if (!ready()) throw new Error('Wait for all ten services to report.');
  return new Map([...replicas].map(([gate,ids]) => [gate,ids.join(',')]));
}

function verify(before, after, except) {
  for (const [gate,ids] of before) {
    if (gate !== except && ids !== after.get(gate)) {
      throw new Error(gate + ' workers changed during measurement. Run the comparison again.');
    }
  }
}

export function delta(before, after) {
  const change = (after / before - 1) * 100;
  if (Math.abs(change) < .05) return 'unchanged';
  return Math.abs(change).toFixed(1) + '% ' + (change > 0 ? 'longer' : 'shorter');
}

export async function compare(gate, target, trials, run, scale, signal) {
  const baseline = await configuration();
  const start = replicas.get(gate).length;
  if (start === target) throw new Error('Choose a different replica count.');
  let reference;

  async function series(label, size) {
    const config = label === 'Before' ? baseline : await configuration();
    verify(baseline, config, gate);
    if (replicas.get(gate).length !== size) throw new Error('Replica count changed. Retry the comparison.');
    const row = document.createElement('div');
    row.innerHTML = '<strong></strong><span></span><b></b><em></em><small></small>';
    $('comparison').append(row);
    row.firstChild.textContent = label + ' · ' + gate + ' ×' + size;
    const times = [];
    const used = new Set();
    let wait = 0, workflows = 0;
    for (let i = 1; i <= trials; i++) {
      const phase = label + ' · ' + i + ' / ' + trials;
      $('verdict').textContent = phase + ' · Running a fresh copy of your program…';
      const sample = await run(phase);
      if (!sample.workers.length) throw new Error('This program does not use ' + gate + '. Choose a service with bit results.');
      if (!reference) reference = sample;
      if (sample.reopened || sample.result !== reference.result || sample.count !== reference.count ||
          sample.gates !== reference.gates || sample.workflows !== reference.workflows) {
        throw new Error('Work or output differed between trials. Comparison discarded.');
      }
      for (const id of sample.workers) {
        if (!config.get(gate).split(',').includes(id)) throw new Error('Unexpected worker. Retry the comparison.');
        used.add(id);
      }
      wait += sample.wait;
      workflows += sample.batchCount;
      times.push(sample.time);
      row.querySelector('span').textContent = times.map(duration).join('  ·  ');
      row.lastChild.textContent = used.size + ' / ' + size + ' replicas used';
      row.querySelector('em').textContent = duration(wait / workflows) + ' / workflow';
      verify(config, await configuration());
      signal.throwIfAborted();
    }
    const median = [...times].sort((a,b) => a-b)[Math.floor(times.length/2)];
    row.querySelector('b').textContent = (trials > 1 ? 'Median ' : 'Time ') + duration(median);
    return {median, mean:wait / workflows, row};
  }

  const before = await series('Before', start);
  await scale();
  const after = await series('After', target);
  for (const result of [before, after]) {
    const fraction = result.median / Math.max(before.median, after.median);
    result.row.style.setProperty('--width', (fraction * 100) + '%');
  }
  $('verdict').textContent = 'Program ' + delta(before.median, after.median) + ' (' +
    (before.median / after.median).toFixed(2) + '× throughput) · Mean ' + gate + ' workflow wait ' +
    delta(before.mean, after.mean) + ' · ' + reference.gates.toLocaleString('en-US') +
    ' ' + gate + (reference.gates === 1 ? ' bit' : ' bits') + ' per run · Output ' + reference.result + '.';
}
