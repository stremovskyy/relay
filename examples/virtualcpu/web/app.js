import {compare, duration, delta, ready} from './compare.js';
import {breakdown, record, refresh, replicas, watch} from './cluster.js';

const $ = id => document.getElementById(id);
const andPath = 'M2 11H16M2 25H16M16 5H30A13 13 0 0 1 30 31H16Z';
const orPath = 'M2 11H18M2 25H18M14 5Q24 18 14 31Q36 32 45 18Q36 4 14 5Z';
const xorPath = orPath + 'M9 5Q19 18 9 31';
const symbols = {
  AND: andPath + 'M43 18H62',
  OR: orPath + 'M45 18H62',
  XOR: xorPath + 'M45 18H62',
  NOT: 'M2 18H17M17 5L43 18L17 31ZM51 18H62',
  NAND: andPath + 'M51 18H62',
  NOR: orPath + 'M53 18H62',
  XNOR: xorPath + 'M53 18H62',
  MUX: 'M2 10H19M2 26H19M19 2L43 9V27L19 34ZM43 18H62M32 30V36',
  SHIFT: 'M5 18H57M45 7L57 18L45 29M17 7L5 18L17 29',
  REG: 'M3 13H18M46 13H61M18 3H46V33H18ZM18 20L25 25L18 30',
};
const inverted = {NOT: 47, NAND: 47, NOR: 49, XNOR: 49};
const names = {MUX:'Multiplexer', REG:'Register', SHIFT:'Shift'};
const meanings = {
  AND: '1 when both inputs are 1.',
  OR: '1 when either input is 1.',
  XOR: '1 when the inputs differ.',
  NOT: 'Inverts input A.',
  NAND: '0 only when both inputs are 1.',
  NOR: '1 only when both inputs are 0.',
  XNOR: '1 when the inputs match.',
  MUX: 'Select S picks A at 0 or B at 1.',
  SHIFT: 'S = 0 shifts left, S = 1 shifts right. A and B are neighboring bits.',
  REG: 'S = 0 keeps A. S = 1 writes the new bit B.',
};
const fmt = n => n.toLocaleString('en-US');
const totals = new Map();
const batches = new Map();
const frames = [];
const drafts = new Map();
let levels, level = 9, selected = 'AND', workflows = 0, reopened = 0, active, resumeID, replayID, preview;
let scaling, previousRun;

for (const [kind, path] of Object.entries(symbols)) {
  const gate = document.createElement('div');
  gate.id = kind;
  gate.className = 'gate';
  const bubble = inverted[kind] ? `<circle cx="${inverted[kind]}" cy="18" r="4"/>` : '';
  gate.innerHTML = `
    <button class="inspect">
      <svg viewBox="0 0 64 36" aria-hidden="true"><path d="${path}"/>${bubble}</svg>
      <span>${kind}</span><b>0</b>
    </button>
    <div class="stepper" role="group" aria-label="${kind} replicas">
      <button aria-label="Decrease ${kind} replicas" title="Remove one ${kind} replica" disabled>−</button>
      <output aria-label="${kind} replica count">—</output>
      <button aria-label="Increase ${kind} replicas" title="Add one ${kind} replica" disabled>+</button>
    </div>`;
  const [inspect, minus, plus] = gate.querySelectorAll('button');
  inspect.title = (names[kind] || kind) + ' · ' + meanings[kind] + ' Select to inspect its workflow.';
  inspect.onclick = () => { selected = kind; probe(); };
  minus.onclick = () => resize(kind, -1);
  plus.onclick = () => resize(kind, 1);
  $('gates').append(gate);
}

function probe() {
  const b = batches.get(selected)?.at(-1);
  for (const gate of $('gates').children) gate.firstElementChild.setAttribute('aria-pressed', gate.id === selected);
  $('probeName').textContent = names[selected] || selected;
  $('journal').hidden = !b;
  $('meaning').textContent = meanings[selected];
  $('worker').textContent = b ? 'Worker ' + b.SampleWorker : '';
  $('sample').textContent = b ? signal(b) : workflows
    ? 'No bit results for this gate yet. Select a lit gate to inspect its workflow.'
    : 'Select a gate symbol to inspect a bit and its Relay workflow.';
}

function signal(b) {
  const p = b.Pins;
  let input = 'A ' + Number(p.A);
  if (b.Gate !== 'NOT') input += '  B ' + Number(p.B);
  if (names[b.Gate]) input += '  S ' + Number(p.Select);
  return 'First bit   ' + input + '  →  ' + Number(b.Bit);
}

$('journal').onclick = () => {
  const list = batches.get(selected);
  const service = selected.toLowerCase();
  $('flowName').textContent = 'bits-' + service + ' → Each(' + service + '.bit)';
  $('flowList').replaceChildren();
  list.forEach((b,i) => {
    const label = (i+1) + ' / ' + list.length + ' · ' + b.instruction + ' · Layer ' + b.depth + ' · ' + b.size + (b.size === 1 ? ' bit' : ' bits');
    $('flowList').add(new Option(label, i));
  });
  $('flowList').value = list.length - 1;
  $('flowList').onchange = () => journal(list[$('flowList').value]);
  journal(list.at(-1));
  $('workflow').showModal();
};

async function journal(b) {
  const url = '/api/runs/' + b.Run;
  $('flowSample').textContent = (b.Reopened ? 'Reopened' : 'New') + ' · ' + duration(b.ElapsedMicros) +
    ' round trip · ' + signal(b) + ' on ' + b.SampleWorker;
  $('flowStatus').textContent = 'Reading Relay status…';
  $('raw').href = url;
  $('raw').textContent = b.Run + ' ↗';
  let message;
  try {
    const response = await fetch(url);
    if (!response.ok) throw new Error();
    const status = await response.json();
    message = status.state + ' · ' + status.items_completed + ' of ' + status.items_total + ' items completed · Revision ' + status.sequence;
  } catch {
    message = 'Could not read this workflow. Close and try again.';
  }
  if ($('raw').getAttribute('href') === url) $('flowStatus').textContent = message;
}

function describe() {
  const l = levels[level-1];
  preview = $('code').value.trim() === l.Program ? l.Preview : null;
  $('goal').textContent = preview?.Goal || 'Custom ' + l.Name + ' program';
  $('expected').textContent = preview?.Expected ?? '—';
  $('action').textContent = preview
    ? 'Press Run program to follow ' + fmt(preview.Gates) + ' bit results across ' + fmt(preview.Workflows) + ' Relay workflows.'
    : 'Press Run program to measure your code. Reset restores the example and its expected output.';
}

function status(text, mode = '') {
  $('status').textContent = text;
  $('status').dataset.mode = mode;
}

function showError(message) {
  $('error').textContent = message;
  $('error').hidden = false;
  status('Stopped', 'error');
  $('action').textContent = 'Check the error below the controls. Edit your input or reset the example to start over.';
}

function buttons() {
  for (const id of ['level','load','reset']) $(id).disabled = !!active;
  $('code').readOnly = !!active;
  $('prev').disabled = !!active || level === 1;
  $('next').disabled = !!active || level === levels.length;
  $('run').disabled = scaling || (!active && !$('code').value.trim());
  capacity();
  $('replay').hidden = !replayID || !!active;
  $('run').classList.toggle('busy', !!active);
  $('run').textContent = scaling ? 'Scaling…' : active ? '■  Stop' : resumeID ? '▶  Resume' : '▶  Run program';
}

function bits(result, values) {
  $('bits').replaceChildren();
  if (result === undefined || level === 8 || level === 4 || level === 10) {
    if (result !== undefined) {
      $('bits').textContent = values.Bits || '0x' + BigInt(result).toString(16).padStart(level === 4 ? 16 : 8,'0');
    }
    return;
  }
  const width = level < 3 ? 1 : level === 5 ? 16 : 8;
  for (const digit of Number(result).toString(2).padStart(width,'0')) {
    const bit = document.createElement('span');
    bit.textContent = digit;
    if (digit === '1') bit.className = 'one';
    $('bits').append(bit);
  }
}

function clear() {
  totals.clear();
  batches.clear();
  breakdown(0);
  reopened = workflows = frames.length = 0;
  $('progress').style.width = '0';
  $('keys').textContent = '0 new · 0 reopened';
  $('stepCount').textContent = '0';
  $('rate').textContent = 'Wall time';
  $('valuesHint').textContent = 'Values appear after the first completed step. Green marks changes.';
  for (const gate of $('gates').children) {
    gate.className = 'gate';
    gate.querySelector('b').textContent = '0';
  }
  for (const id of ['calls','runs']) $(id).textContent = '0';
  $('steps').replaceChildren();
  $('registers').replaceChildren();
  $('output').textContent = '—';
  $('time').textContent = '0.00 s';
  $('activity').textContent = 'Bit results by service';
  $('current').textContent = 'Completed steps';
  $('error').hidden = true;
  bits();
  probe();
}

function edit() {
  drafts.set(level, $('code').value);
  const count = $('code').value.split('\n').length;
  $('numbers').textContent = Array.from({length:count}, (_,i) => i+1).join('\n');
  $('numbers').scrollTop = $('code').scrollTop;
  resumeID = replayID = null;
  previousRun = null;
  $('experiment').hidden = true;
  scaleHint();
  clear();
  describe();
  status('Ready');
  buttons();
}

function choose(n) {
  level = n;
  $('level').value = n;
  $('sourceTitle').textContent = n < 9 ? 'Circuit input' : n === 10 ? 'RV32IM program' : 'Program';
  $('hint').textContent = levels[n-1].Hint;
  $('code').value = drafts.get(n) ?? levels[n-1].Program;
  $('code').scrollTop = 0;
  edit();
}

function inspect(index) {
  const frame = frames[index];
  for (const [i,button] of Array.from($('steps').children).entries()) button.setAttribute('aria-pressed', index === i);
  $('registers').replaceChildren();
  const count = frame.Count - (frames[index-1]?.Count || 0);
  $('valuesHint').textContent = 'After step ' + (index + 1) + (count
    ? ' · Green marks changed values.' : ' · The controller stopped here without calling a gate.');
  const prev = frames[index-1]?.Values || {};
  for (const [name,value] of Object.entries(frame.Values)) {
    const cell = document.createElement('div');
    const display = document.createElement('b');
    display.textContent = value;
    cell.append(name,display);
    if (value !== (prev[name] || '0')) cell.className = 'changed';
    $('registers').append(cell);
  }
}

function update(e) {
  $('calls').textContent = fmt(e.Count);
  if (e.Type === 'error') throw new Error(e.Result);
  if (e.Type === 'step') {
    const button = document.createElement('button');
    const previous = frames.at(-1);
    const runs = document.createElement('span');
    const bits = document.createElement('span');
    runs.textContent = fmt(workflows - (previous?.workflows || 0));
    bits.textContent = fmt(e.Count - (previous?.Count || 0));
    const index = frames.push({...e, workflows}) - 1;
    button.append(e.Instruction, runs, bits);
    button.onclick = () => inspect(index);
    $('steps').append(button);
    $('steps').scrollTop = $('steps').scrollHeight;
    $('stepCount').textContent = frames.length;
    inspect(index);
  }
  if (e.Type === 'layer') {
    $('current').textContent = e.Instruction;
    $('activity').textContent = 'Layer ' + e.Depth + ' / ' + e.Layers + ' · Bit results';
    for (const gate of $('gates').children) gate.classList.remove('lit');
    for (const b of e.Batches) {
      workflows++;
      if (b.Reopened) reopened++;
      record(b);
      const gate = $(b.Gate);
      const size = Object.values(b.Workers).reduce((a,n) => a+n, 0);
      const total = (totals.get(b.Gate) || 0) + size;
      totals.set(b.Gate, total);
      if (!batches.has(b.Gate)) batches.set(b.Gate, []);
      batches.get(b.Gate).push({...b, size, instruction:e.Instruction, depth:e.Depth});
      gate.classList.add('lit', 'used');
      gate.querySelector('b').textContent = fmt(total);
    }
    $('runs').textContent = fmt(workflows);
    $('keys').textContent = fmt(workflows-reopened) + ' new · ' + fmt(reopened) + ' reopened';
    $('progress').style.width = 100 * (preview ? e.Count / preview.Gates : e.Depth / e.Layers) + '%';
    $('action').textContent = preview
      ? fmt(e.Count) + ' of ' + fmt(preview.Gates) + ' bit results received. Select a service to inspect a workflow.'
      : 'Progress shows the current instruction. Each layer waits for every bit from the previous layer.';
    breakdown(e.Count);
    probe();
  }
  if (e.Type === 'done') {
    $('output').textContent = e.Result;
    bits(e.Result, frames.at(-1).Values);
    $('progress').style.width = '100%';
    $('current').textContent = 'Completed steps';
    $('activity').textContent = totals.size + ' of 10 used · Bit results';
    if (!batches.has(selected) && batches.size) selected = batches.keys().next().value;
    probe();
    const match = !preview || preview.Expected === e.Result;
    status(!match ? 'Output mismatch' : preview ? 'Output matched' : 'Complete', match ? 'done' : 'error');
    $('action').textContent = !match ? 'Check the trace below to see where the output changed.'
      : !workflows ? 'This program finished without requesting any gates.'
      : reopened === workflows ? 'Relay reopened every workflow. Compare the handler attempts below with the first run.'
      : 'Inspect a gate or select a trace step. Replay uses the same keys to read saved results.';
    $('time').textContent = duration(e.ElapsedMicros);
    $('rate').textContent = fmt(Math.round(e.Count * 1e6 / e.ElapsedMicros)) + ' results/s';
  }
}

async function execute(ID, mode) {
  clear();
  status(mode, 'busy');
  $('action').textContent = mode === 'Replaying' || mode === 'Resuming'
    ? 'Reopening saved Relay workflows and waiting for any unfinished work…'
    : 'Preparing the first circuit. Watch the gate services light up as Relay returns each layer.';
  const start = performance.now();
  let result;
  const interval = setInterval(() => {
    if (result?.Type === 'done') return;
    $('time').textContent = ((performance.now()-start)/1000).toFixed(2) + ' s';
  }, 100);
  try {
    const response = await fetch('/api/run', {
      method:'POST', signal:active.signal, headers:{'Content-Type':'application/json'},
      body:JSON.stringify({ID,Level:level,Program:$('code').value}),
    });
    if (!response.ok) throw new Error(await response.text());
    const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
    let buffer = '';
    while (true) {
      const {done,value} = await reader.read();
      if (done) break;
      const lines = (buffer + value).split('\n');
      buffer = lines.pop();
      for (const line of lines) {
        result = JSON.parse(line);
        update(result);
      }
    }
    if (result?.Type !== 'done') throw new Error('Stream ended before completion');
    return result;
  } finally {
    clearInterval(interval);
    for (const gate of $('gates').children) gate.classList.remove('lit');
  }
}

async function run(replay = false) {
  if (active) { active.abort(); return; }
  const fresh = !replay && !resumeID;
  const ID = replay ? replayID : resumeID || crypto.randomUUID();
  $('experiment').hidden = true;
  scaleHint();
  active = new AbortController();
  replayID = null;
  buttons();
  try {
    const result = await execute(ID, replay ? 'Replaying' : resumeID ? 'Resuming' : 'Running');
    if (fresh && !reopened && ready()) {
      const sizes = new Map([...replicas].map(([gate,ids]) => [gate,ids.length]));
      const time = result.ElapsedMicros;
      if (previousRun && previousRun.output === result.Result && previousRun.count === result.Count) {
        const changes = [];
        for (const [gate,n] of sizes) {
          const prev = previousRun.sizes.get(gate);
          if (prev !== n) changes.push(gate + ' ×' + prev + ' → ×' + n);
        }
        const diff = duration(previousRun.time) + ' → ' + duration(time) + ' · ' + delta(previousRun.time, time);
        $('action').textContent = (changes.join(', ') || 'Same replica counts') + ' · ' + diff + ' vs previous fresh run.';
      }
      previousRun = {sizes, time, output:result.Result, count:result.Count};
    }
    resumeID = null;
    if (workflows) replayID = ID;
  } catch (err) {
    resumeID = !active.signal.aborted && frames.length === 0 && workflows === 0 ? null : ID;
    if (active.signal.aborted) {
      status('Stopped');
      $('action').textContent = 'Accepted workflows may still finish. Resume reuses their keys and continues the program.';
    } else showError(err.message);
  } finally {
    active = null;
    buttons();
  }
}

function capacity() {
  $('autoTest').disabled = !!active;
  for (const gate of $('gates').children) {
    const n = replicas.get(gate.id)?.length;
    const [minus, count, plus] = gate.querySelector('.stepper').children;
    const value = scaling === gate.id ? '…' : String(n ?? '—');
    if (count.textContent !== value) count.textContent = value;
    const locked = !!active || n === undefined || ($('autoTest').checked && (!ready() || !$('code').value.trim()));
    minus.disabled = locked || n <= 1;
    plus.disabled = locked || n >= 4;
  }
}

function scaleHint() {
  $('scaleHint').textContent = $('autoTest').checked
    ? '− / + runs three trials before and after scaling.'
    : 'Use − / + to scale replicas. Run again to compare times.';
}

async function resize(Gate, step) {
  if (active) return;
  const Replicas = replicas.get(Gate).length + step;
  const test = $('autoTest').checked;
  selected = Gate;
  probe();
  active = new AbortController();
  $('error').hidden = true;
  $('experiment').hidden = !test;
  $('comparison').replaceChildren();
  $('verdict').textContent = 'Checking worker reports…';
  buttons();

  async function scale() {
    active.signal.throwIfAborted();
    scaling = Gate;
    buttons();
    $('scaleHint').textContent = 'Scaling ' + Gate + ' to ' + Replicas + '…';
    if (test) $('verdict').textContent = 'Waiting for the new worker count…';
    const response = await fetch('/api/scale', {
      method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({Gate,Replicas}),
    });
    if (!response.ok) throw new Error(await response.text());
    await refresh();
    scaling = null;
    buttons();
    $('scaleHint').textContent = Gate + ' ×' + Replicas + (test ? ' · Measuring the new size…'
      : previousRun ? ' · Run again to compare with ' + duration(previousRun.time) + '.' : ' · Ready for a fresh run.');
  }

  async function sample(phase) {
    active.signal.throwIfAborted();
    const result = await execute(crypto.randomUUID(), phase);
    const workers = new Set();
    const group = batches.get(Gate) || [];
    let wait = 0;
    for (const b of group) {
      wait += b.ElapsedMicros;
      for (const id of Object.keys(b.Workers)) workers.add(id);
    }
    if (preview && preview.Expected !== result.Result) throw new Error('Unexpected output. Check the trace.');
    return {result:result.Result, count:result.Count, time:result.ElapsedMicros,
      gates:totals.get(Gate), workers:[...workers], workflows, reopened, wait, batchCount:group.length};
  }

  try {
    if (test) {
      replayID = resumeID = null;
      previousRun = null;
      await compare(Gate, Replicas, 3, sample, scale, active.signal);
      scaleHint();
      $('action').textContent = 'Comparison complete. The trace shows the final trial. Both sizes are shown below the gates.';
    } else await scale();
  } catch (err) {
    $('scaleHint').textContent = active.signal.aborted ? 'Comparison stopped.' : err.message;
    $('verdict').textContent = $('scaleHint').textContent;
    if (test) {
      status('Comparison stopped');
      $('action').textContent = $('verdict').textContent;
    }
  } finally {
    scaling = null;
    active = null;
    buttons();
  }
}

$('guide').onclick = () => $('help').showModal();
try {
  levels = await (await fetch('/api/levels')).json();
  levels.forEach((l,i) => $('level').add(new Option('Level ' + String(i+1).padStart(2,'0') + '   /   ' + l.Name, i+1)));
  choose(level);
  watch(capacity);
  $('autoTest').onchange = () => { scaleHint(); capacity(); };
  $('level').onchange = () => choose(Number($('level').value));
  $('prev').onclick = () => choose(level-1);
  $('next').onclick = () => choose(level+1);
  $('reset').onclick = () => { drafts.delete(level); choose(level); };
  $('load').onclick = () => $('file').click();
  $('file').onchange = async () => {
    const file = $('file').files[0];
    if (!file) return;
    $('file').value = '';
    if (file.size > 16384) { showError('Choose a text file under 16 KiB'); return; }
    const text = await file.text();
    if (active) return;
    if (/\.(s|hex)$/i.test(file.name)) choose(10);
    $('code').value = text;
    edit();
  };
  $('code').oninput = edit;
  $('code').onscroll = () => { $('numbers').scrollTop = $('code').scrollTop; };
  $('run').onclick = () => run();
  $('replay').onclick = () => run(true);
  document.onkeydown = e => {
    if ((e.metaKey || e.ctrlKey) && e.key === 'Enter' && !active && !$('run').disabled && !document.querySelector('dialog[open]')) run();
  };
} catch (err) { showError('Could not load levels. ' + err.message); }
