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
const totals = new Map();
const samples = new Map();
const workers = new Set();
const frames = [];
const drafts = new Map();
let levels, level = 9, selected = 'XOR', workflows = 0, active, resumeID;

for (const [kind, path] of Object.entries(symbols)) {
  const button = document.createElement('button');
  button.id = kind;
  button.className = 'gate';
  button.title = names[kind] || kind;
  const bubble = inverted[kind] ? `<circle cx="${inverted[kind]}" cy="18" r="4"/>` : '';
  button.innerHTML = `<svg viewBox="0 0 64 36" aria-hidden="true"><path d="${path}"/>${bubble}</svg><span>${kind}</span><b>0</b>`;
  button.onclick = () => { selected = kind; probe(); };
  $('gates').append(button);
}

function probe() {
  const b = samples.get(selected);
  for (const gate of $('gates').children) gate.setAttribute('aria-pressed', gate.id === selected);
  $('probeName').textContent = names[selected] || selected;
  $('journal').hidden = !b;
  $('worker').textContent = b ? Object.keys(b.Workers).join(' · ') : '';
  $('sample').textContent = 'No calls yet';
  if (!b) return;
  const p = b.Pins;
  let input = 'A ' + Number(p.A);
  if (selected !== 'NOT') input += '  B ' + Number(p.B);
  if (names[selected]) input += '  S ' + Number(p.Select);
  $('sample').textContent = input + '  →  ' + Number(b.Bit);
  $('journal').href = '/api/runs/' + b.Run;
  $('journal').title = b.Run;
}

function status(text, mode = '') {
  $('status').textContent = text;
  $('status').dataset.mode = mode;
}

function showError(message) {
  $('error').textContent = message;
  $('error').hidden = false;
  status('Stopped');
}

function buttons() {
  for (const id of ['level','load','reset']) $(id).disabled = !!active;
  $('code').readOnly = !!active;
  $('prev').disabled = !!active || level === 1;
  $('next').disabled = !!active || level === levels.length;
  $('run').disabled = false;
  $('run').classList.toggle('busy', !!active);
  $('run').textContent = active ? '■  Stop' : resumeID ? '▶  Resume' : '▶  Run program';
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
  samples.clear();
  workers.clear();
  workflows = frames.length = 0;
  for (const gate of $('gates').children) {
    gate.className = 'gate';
    gate.querySelector('b').textContent = '0';
  }
  for (const id of ['workers','calls','runs']) $(id).textContent = '0';
  $('steps').replaceChildren();
  $('registers').replaceChildren();
  $('output').textContent = '—';
  $('time').textContent = '0.00 s';
  $('activity').textContent = 'Select a gate to inspect its signals';
  $('current').textContent = 'Run to inspect each instruction';
  $('error').hidden = true;
  bits();
  probe();
}

function edit() {
  drafts.set(level, $('code').value);
  const count = $('code').value.split('\n').length;
  $('numbers').textContent = Array.from({length:count}, (_,i) => i+1).join('\n');
  $('numbers').scrollTop = $('code').scrollTop;
  resumeID = null;
  clear();
  status('Ready');
  buttons();
}

function choose(n) {
  level = n;
  $('level').value = n;
  $('hint').textContent = levels[n-1].Hint;
  $('code').value = drafts.get(n) ?? levels[n-1].Program;
  $('code').scrollTop = 0;
  edit();
}

function inspect(index) {
  const frame = frames[index];
  for (const [i,button] of Array.from($('steps').children).entries()) button.setAttribute('aria-pressed', index === i);
  $('registers').replaceChildren();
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
  $('calls').textContent = e.Count.toLocaleString('en-US');
  if (e.Type === 'error') throw new Error(e.Result);
  if (e.Type === 'step') {
    const button = document.createElement('button');
    const count = document.createElement('span');
    count.textContent = '+' + (e.Count - (frames.at(-1)?.Count || 0));
    const index = frames.push(e) - 1;
    button.append(e.Instruction, count);
    button.onclick = () => inspect(index);
    $('steps').append(button);
    $('steps').scrollTop = $('steps').scrollHeight;
    inspect(index);
  }
  if (e.Type === 'layer') {
    $('current').textContent = e.Instruction;
    $('activity').textContent = 'Depth ' + e.Depth + ' / ' + e.Layers;
    for (const gate of $('gates').children) gate.classList.remove('lit');
    for (const b of e.Batches) {
      workflows++;
      const gate = $(b.Gate);
      let total = totals.get(b.Gate) || 0;
      for (const [id,n] of Object.entries(b.Workers)) { workers.add(id); total += n; }
      totals.set(b.Gate,total);
      samples.set(b.Gate,b);
      gate.classList.add('lit','used');
      gate.querySelector('b').textContent = total.toLocaleString('en-US');
    }
    $('runs').textContent = workflows.toLocaleString('en-US');
    $('workers').textContent = workers.size;
    probe();
  }
  if (e.Type === 'done') {
    $('output').textContent = e.Result;
    bits(e.Result,frames.at(-1).Values);
    $('current').textContent = frames.length === 1 ? '1 step' : frames.length + ' steps';
    $('activity').textContent = totals.size + ' of 10 gate types used';
    status('Complete','done');
  }
}

async function run() {
  if (active) { active.abort(); return; }
  const ID = resumeID || crypto.randomUUID();
  active = new AbortController();
  clear();
  status(resumeID ? 'Resuming' : 'Running','busy');
  buttons();
  const start = performance.now();
  const timer = () => { $('time').textContent = ((performance.now()-start)/1000).toFixed(2) + ' s'; };
  const interval = setInterval(timer,100);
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
      for (const line of lines) update(JSON.parse(line));
    }
    if ($('status').dataset.mode !== 'done') throw new Error('Stream ended before completion');
    resumeID = null;
  } catch (err) {
    resumeID = !active.signal.aborted && frames.length === 0 && workflows === 0 ? null : ID;
    if (active.signal.aborted) status('Stopped');
    else showError(err.message);
  } finally {
    clearInterval(interval);
    timer();
    active = null;
    for (const gate of $('gates').children) gate.classList.remove('lit');
    buttons();
  }
}

$('guide').onclick = () => $('help').showModal();
try {
  levels = await (await fetch('/api/levels')).json();
  levels.forEach((l,i) => $('level').add(new Option(String(i+1).padStart(2,'0') + '   /   ' + l.Name, i+1)));
  choose(level);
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
    if (/\.(s|hex)$/i.test(file.name)) choose(10);
    $('code').value = text;
    edit();
  };
  $('code').oninput = edit;
  $('code').onscroll = () => { $('numbers').scrollTop = $('code').scrollTop; };
  $('run').onclick = run;
  document.onkeydown = e => {
    if ((e.metaKey || e.ctrlKey) && e.key === 'Enter' && !active && !$('help').open) run();
  };
} catch (err) { showError('Could not load levels. ' + err.message); }
