// Each row is one container. A byte records peak overlap in a 200 ms bin.
// Keep short operations visible without inventing a minimum duration.
const step = 200;
const $ = (id) => document.getElementById(id);
const fmt = (n) => n.toLocaleString('en-US');
const symbols = { '*': '×', '/': '÷', '-': '−', sqrt: '√' };
const groups = ['caller', 'camera', 'trace', 'mirror', 'vector', 'scalar', 'film'];
const colours = ['#b69aff', '#5edbd7', '#ffab78', '#83a8ff', '#f086b8', '#dce176', '#5edbd7'];
const rows = new Map();
let current, held, selected;
for (const role of groups) {
  $('group').add(new Option(role[0].toUpperCase() + role.slice(1), role));
}
function scope() {
  return $('group').value || 'scalar';
}

function equation(n) {
  const round = (v) => Number(v.toPrecision(5));
  const expression =
    n.Op === 'sqrt' ? '√' + round(n.A) : round(n.A) + ' ' + (symbols[n.Op] || n.Op) + ' ' + round(n.B);
  return expression + ' ≈ ' + round(n.Value);
}

function details(state) {
  const { frame, instances } = state;
  const chosen = instances.find((item) => item.id === selected);
  const role = chosen?.role || scope();
  const items = {};
  let latest,
    waits = 0,
    waited = 0,
    busy = 0;
  for (const item of instances) {
    if (chosen ? item !== chosen : item.role !== role) continue;
    const data = frame.Live[item.id];
    if (!data) continue;
    waits += data.Waits || 0;
    waited += data.WaitMicros || 0;
    busy += data.BusyMicros || 0;
    for (const [op, count] of Object.entries(data.Items)) items[op] = (items[op] || 0) + count;
    if (data.Number && (!latest || data.At > latest.At)) latest = data;
  }
  $('scope').textContent = chosen ? role + ' · ' + chosen.id.slice(0, 8) : 'All ' + role + ' replicas';
  $('clearScope').hidden = !chosen;
  const labels = role === 'scalar' ? ['+', '-', '*', '/', 'sqrt'] : Object.keys(items).sort();
  const breakdown = $('breakdown');
  breakdown.replaceChildren();
  for (const op of labels) {
    const tag = document.createElement('span');
    const label = document.createElement('b');
    label.textContent = symbols[op] || op;
    tag.append(label, ' ' + fmt(items[op] || 0));
    breakdown.append(tag);
  }
  $('example').textContent = latest
    ? 'Last sampled lane   ' + equation(latest.Number)
    : !Object.keys(items).length
      ? 'No work recorded for this selection.'
      : waits
        ? fmt(waits) +
          ' waits on ' +
          targets[role] +
          ' · ' +
          (waited / 1e6).toFixed(2) +
          ' cumulative seconds · ' +
          pct(waited / busy) +
          ' of handler time'
        : 'Handler starts by operation, including repeated attempts.';
}

function createRow(id, role) {
  const row = document.createElement('button');
  row.type = 'button';
  row.className = 'replica';
  row.style.setProperty('--shade', colours[groups.indexOf(role)]);
  row.innerHTML =
    '<span class="roleLabel"></span><code></code><svg viewBox="0 0 1000 24" preserveAspectRatio="none" aria-hidden="true"><path/></svg><span class="busy"></span><span class="peak"></span><span class="starts"></span><span class="last"></span>';
  row.querySelector('.roleLabel').textContent = role;
  row.querySelector('code').textContent = id.slice(0, 8);
  row.title = 'Inspect ' + role + ' · ' + id;
  const chart = row.querySelector('svg');
  chart.onpointermove = (event) => {
    const state = held || current;
    const data = state?.frame.Live[id];
    if (!data) return;
    const width = Number($('windowSize').value);
    const box = chart.getBoundingClientRect();
    const bin = Math.floor(((event.clientX - box.left) * width) / box.width);
    const history = atob(data.History);
    const index = history.length - width + bin + (state.end - data.At) / step;
    const peak = history.charCodeAt(index) || 0;
    const ago = ((width - 1 - bin) * step) / 1000;
    row.title = role + ' · ' + id + ' · ' + ago.toFixed(1) + ' s before chart end · peak ' + peak;
  };
  row.onclick = () => {
    selected = selected === id ? undefined : id;
    draw();
  };
  rows.set(id, row);
  return row;
}

function plot(row, data, slots, end) {
  const history = data ? atob(data.History) : '';
  const width = Number($('windowSize').value);
  const unit = 1000 / width;
  const offset = data ? (end - data.At) / step : 0;
  let line = '';
  for (let i = 0; i < width; i++) {
    const peak = history.charCodeAt(history.length - width + i + offset);
    if (!peak) continue;
    const h = Math.min(24, 3 + (21 * peak) / slots);
    line += 'M' + i * unit + ' 24v-' + h + 'h' + (unit - 1) + 'v' + h + 'Z';
  }
  row.querySelector('path').setAttribute('d', line);
}

// Only Run IDs can tie a waiting parent to a worker. Service names below
// describe the plan, including cases where no handler is in a sample.
const targets = {
  caller: 'Camera (probe)',
  camera: 'Trace → Film',
  trace: 'Mirror',
  mirror: 'Vector',
  vector: 'Scalar',
};
const label = (role) => role[0].toUpperCase() + role.slice(1);
const pct = (x) => (x > 0 && x < 0.01 ? '<1%' : x > 0.99 && x < 1 ? '>99%' : Math.round(100 * x) + '%');

function waitMap(state) {
  const { frame, instances, now } = state;
  const running = new Map();
  const waits = [];
  const table = $('waitRows');
  const rows = [];
  let end = Math.max(frame.Updated, ...Object.values(frame.Live).map((s) => s.Measured || 0));
  if (!frame.Stopped && frame.Finished < frame.Total) end = Math.max(end, now);
  const elapsed = Math.max(1, end - frame.Started);
  for (const role of groups) {
    const replicas = instances.filter((i) => i.role === role);
    let busy = 0,
      waited = 0,
      waiting = 0;
    for (const { id, offline } of replicas) {
      const data = frame.Live[id];
      if (!data) continue;
      busy += data.BusyMicros || 0;
      waited += data.WaitMicros || 0;
      if (offline || now - data.Measured > 2000) continue;
      for (const run of Object.keys(data.Runs || {})) {
        if (!running.has(run)) running.set(run, []);
        running.get(run).push(label(role) + ' ' + id.slice(0, 8));
      }
      for (const [key, start] of Object.entries(data.Waiting || {})) {
        waits.push({ id, role, run: key.split('/')[0], age: Math.max(0, now - start) });
        waiting++;
      }
    }
    const slots = replicas.length * frame.Slots[role];
    const load = slots ? Math.min(1, (busy - waited) / (1000 * elapsed * slots)) : 0;
    const share = busy ? waited / busy : 0;
    const queue = frame.Queues?.[role];
    rows.push({ role, load, share, queue, busy, waiting, waited });
  }
  table.replaceChildren();
  for (const { role, load, share, queue, busy, waiting, waited } of rows) {
    const row = table.insertRow();
    const child = role === 'caller' && !waited ? 'Camera (async)' : waited || waiting ? targets[role] : '—';
    const cells = [
      label(role),
      child,
      waiting,
      busy ? pct(share) : '—',
      busy ? pct(load) : '—',
      queue?.Pending ?? '—',
      queue?.Pending ? fmt(queue.OldestMillis) + ' ms' : '—',
    ];
    for (const value of cells) row.insertCell().textContent = value;
    row.classList.toggle('blocked', waiting > 0);
    row.title = label(role) + ' · ' + (waited / 1e6).toFixed(2) + ' cumulative seconds in child waits';
  }
  $('waitState').textContent =
    waits.length + ' waiting · ' + (frame.Stopped ? 0 : frame.Issued - frame.Finished) + ' tiles in flight';
  $('suggestion').textContent = suggest(rows, elapsed);
  const edges = $('edges');
  edges.replaceChildren();
  const visible = waits.filter((w) =>
    selected ? w.id === selected : !$('group').value || $('group').value === w.role
  );
  $('pathTitle').textContent = 'Waiting replicas · ' + visible.length + ' child runs';
  if (!visible.length) edges.textContent = 'No active child waits in this selection.';
  else {
    const head = document.createElement('div');
    head.innerHTML = '<span>Waiting</span><span>Observed executor</span><span>Child run</span><span>Elapsed</span>';
    head.className = 'unmatched';
    edges.append(head);
  }
  for (const w of visible.sort((a, b) => b.age - a.age)) {
    const row = document.createElement('div');
    const workers = running.get(w.run);
    row.classList.toggle('unmatched', !workers);
    const target = workers ? workers.join(', ') : targets[w.role] + ' · no sampled handler';
    for (const text of [
      label(w.role) + ' ' + w.id.slice(0, 8),
      '→ ' + target,
      w.run.slice(0, 9),
      fmt(w.age) + ' ms',
    ]) {
      const part = document.createElement('span');
      part.textContent = text;
      row.append(part);
    }
    row.title = 'Child run ' + w.run;
    edges.append(row);
  }
}

function suggest(rows, elapsed) {
  if (!rows.some((r) => r.busy)) return 'Waiting for handler activity.';
  if (elapsed < 1000) return 'Short sample. Run a longer frame to compare worker load.';

  const loaded = rows
    .filter((r) => r.role !== 'caller' && r.load >= 0.75 && r.share < 0.25)
    .sort((a, b) => b.load - a.load)[0];
  if (loaded)
    return (
      'Try one more ' +
      label(loaded.role) +
      ' replica first. Local work occupied ' +
      pct(loaded.load) +
      ' of its slots. Compare the same frame again.'
    );
  const queued = rows
    .filter((r) => r.queue?.Pending > 0 && r.queue.OldestMillis >= 500)
    .sort((a, b) => b.queue.OldestMillis - a.queue.OldestMillis)[0];
  if (queued)
    return (
      'Check ' +
      label(queued.role) +
      ' delivery first. The oldest broker message has waited ' +
      fmt(queued.queue.OldestMillis) +
      ' ms. Check consumers before scaling.'
    );
  const chain = rows.filter((r) => targets[r.role] && r.share > 0.5).at(-1);
  if (chain)
    return (
      label(chain.role) +
      ' spent ' +
      pct(chain.share) +
      ' of handler time waiting on ' +
      targets[chain.role] +
      '. No clear slot bottleneck. Check delivery and journal time before scaling.'
    );
  return 'No clear slot bottleneck. Keep the scene and settings fixed when comparing replica counts.';
}

function draw() {
  const state = held || current;
  if (!state) return;
  const { frame, end, now } = state;
  const group = $('group').value;
  const instances = group ? state.instances.filter((item) => item.role === group) : state.instances;
  let running = 0;
  const list = $('replicas');
  for (const [id, row] of rows) {
    if (!instances.some((item) => item.id === id)) {
      row.remove();
      rows.delete(id);
    }
  }
  for (const [i, { id, role, offline }] of instances.entries()) {
    const row = rows.get(id) || createRow(id, role);
    if (list.children[i] !== row) list.insertBefore(row, list.children[i] || null);
    const data = frame.Live[id];
    const stale = data?.Active > 0 && now - data.At > 2000;
    const active = offline || stale ? 0 : data?.Active || 0;
    running += active;
    row.classList.toggle('working', active > 0);
    row.classList.toggle('quiet', !data);
    row.setAttribute('aria-pressed', id === selected);
    row.querySelector('.busy').textContent = offline ? 'Left' : stale ? 'Stale' : active;
    row.querySelector('.peak').textContent = data?.Peak || 0;
    row.querySelector('.starts').textContent = fmt(data?.Calls || 0);
    row.querySelector('.last').textContent = data ? symbols[data.Last] || data.Last : '—';
    plot(row, data, frame.Slots[role], end);
  }
  $('activityState').textContent = held
    ? 'Frozen'
    : running
      ? running + ' active'
      : frame.Stopped
        ? 'Stopped'
        : frame.Finished === frame.Total
          ? 'Complete'
          : frame.Paused
            ? 'Paused'
            : 'Idle';
  $('activityState').classList.toggle('working', !!running && !held);
  $('freeze').textContent = held ? 'Resume chart' : 'Freeze';
  $('freeze').setAttribute('aria-pressed', !!held);
  const seconds = (Number($('windowSize').value) * step) / 1000;
  $('scaleStart').textContent = '−' + seconds + 's';
  $('scaleEnd').textContent = held || now - end > 1000 ? 'Last event' : 'Now';
  details(state);
  waitMap(state);
}

export function activity(frame, nodes) {
  if (!frame || !nodes) return;
  if (current?.frame.Frame !== frame.Frame) {
    $('freeze').textContent = 'Freeze';
    $('freeze').setAttribute('aria-pressed', 'false');
    held = selected = undefined;
    current = undefined;
    rows.clear();
    $('replicas').replaceChildren();
  }
  document.querySelector('.waitMap').hidden = !frame.Live && !held;
  if (!frame.Live) {
    if (!held) {
      $('activityState').textContent = 'Unavailable';
      $('replicas').replaceChildren();
      $('scope').textContent = 'Waiting for telemetry';
      $('example').textContent = '';
      $('breakdown').replaceChildren();
      $('clearScope').hidden = true;
    }
    return;
  }
  const instances = [];
  for (const role of groups) {
    const ids = nodes[role] || [];
    const previous = Object.keys(frame.Live).filter((id) => frame.Live[id].Role === role && !ids.includes(id));
    for (const id of [...ids].sort().concat(previous.sort())) {
      instances.push({ role, id, offline: !ids.includes(id) });
    }
  }
  const now = Date.now();
  const last = Math.max(0, ...Object.values(frame.Live).map((s) => s.At));
  const settled =
    frame.Stopped || frame.Finished === frame.Total || (frame.Paused && frame.Issued === frame.Finished);
  const end = settled && last ? last : Math.max(last, now - (now % step));
  current = { frame, instances, now, end };
  if (!held) draw();
}

$('freeze').onclick = () => {
  held = held ? undefined : current;
  draw();
};
$('windowSize').onchange = draw;
$('group').onchange = () => {
  selected = undefined;
  draw();
};
$('clearScope').onclick = () => {
  selected = undefined;
  draw();
};
