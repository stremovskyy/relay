import { activity } from './activity.js';
let instances;
const $ = (selector) => document.querySelector(selector);
const form = $('form'),
  canvas = $('canvas'),
  ctx = canvas.getContext('2d');
const colours = ['#b69aff', '#5edbd7', '#ffab78', '#83a8ff', '#f086b8', '#dce176', '#7795c0', '#a8f7c9'];
const heat = [
  [20, 16, 47],
  [89, 63, 171],
  [219, 69, 140],
  [255, 156, 87],
  [255, 246, 176],
];
const legends = {
  Beauty: 'Click a pixel to trace its first RGB sample at scalar resolution.',
  Rays: 'Peak channel cost · mean rays per sample, including shadows · dark 1 → bright 24+',
  Depth: 'Deepest bounce across samples and channels · dark 0 → bright max bounces',
  Time: 'Slowest band per tile, including nested waits · dark 0 → bright 250 ms+',
  Workers: 'Red, green and blue workers from left to right. Click a tile to read its original run.',
};
const tiles = new Map(),
  workers = new Map();
let activeTrace = [];
let frame,
  cursor = 0,
  rays = 0,
  view = 'Beauty',
  scaling = false;

async function api(path, data) {
  const response = await fetch(
    '/api/' + path,
    data === undefined
      ? {}
      : {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(data),
        }
  );
  if (!response.ok)
    throw new Error(response.status === 400 ? 'Invalid settings or stale frame' : 'Caller unavailable');
  if (response.status === 202) return null;
  if (response.status !== 204) return response.json();
}

let dismiss;
function warn(message) {
  $('#error').textContent = message;
  $('#error').hidden = false;
  clearTimeout(dismiss);
  dismiss = setTimeout(() => ($('#error').hidden = true), 5000);
}

const fields = {
  preset:
    'Loads a combination of settings. It leaves the scene and glass paths unchanged. Click Render frame to apply it.',
  Scene:
    'The five geometry scenes quadruple the number of spheres at each step. Keep the other settings fixed to compare the number of intersection tests.',
  Mode: 'Recursive follows both reflection and transmission through glass until their contribution fades. Monte Carlo chooses one path per hit. It usually traces fewer rays but can look noisy at low sample counts.',
  Width:
    'Image dimensions in pixels. Doubling both sides launches four times as many primary rays. Try 16 × 9 or smaller for remote arithmetic.',
  Size: 'Tile edge in pixels, from 1 to 96. Smaller tiles spread work across more workers and update sooner. Larger tiles need fewer workflows. A frame can hold up to 65,536 tiles.',
  Samples:
    '1–1,024 camera samples per pixel in each colour. More samples smooth jagged edges and reduce noise. Doubling samples doubles primary rays.',
  Bounces:
    'Each ray can continue for 1–24 steps. Increase this to see deeper reflections and paths through glass. Dim paths end early.',
  Level:
    'Bands traces RGB locally. Mirror handles every ray direction and reflection. Vector splits those into three ordered stages. Scalar runs the individual arithmetic columns. Each level adds calls and journal writes.',
  Packet:
    'Group 1–256 paths from one band per math call. Larger packets usually save calls. With Scalar and size 1 each arithmetic operation is a separate call. Bands uses local math.',
  Window:
    'Admit 1–32 tiles across all callers. Each can offer three bands at once. Raise this if Trace workers are idle. More concurrent tiles also use more memory and journal space.',
  Seconds:
    'Wall-clock budget of 1–3,600 seconds from the start, including pauses. At expiry Trace stops and saved tiles remain visible. Use equal budgets to compare stress runs.',
};
const roles = {
  caller:
    'Admits tiles and saves results. All callers share one active tile limit. Adding replicas helps recovery.',
  camera:
    'Each tile opens one exposure. Camera fans out to independent red, green and blue bands, then sends their combined result to Film.',
  trace:
    'One handler traces one colour band. Each replica reserves one slot for dispatch in remote math modes. Add replicas to run more bands at once.',
  mirror:
    'Processes packets from independent bands concurrently. In Vector and Scalar modes it waits for the three ordered vector stages.',
  vector:
    'Dot, factor and apply run in sequence per packet. Different packets can overlap. In Scalar mode each stage can send independent axes together.',
  scalar:
    'Up to three independent axes in a batch can run together. Each column applies the same operation across its packet. Reductions wait for their inputs.',
  film: 'Joins three completed colour bands and develops one tile. Different tiles can be developed in parallel.',
};
const hint = $('#hint');
let activeHelp, pinned;
function hideHelp() {
  hint.hidden = true;
  activeHelp?.setAttribute('aria-expanded', 'false');
  activeHelp = null;
  pinned = false;
}
function help(host, label, text) {
  const button = document.createElement('button');
  button.type = 'button';
  button.className = 'help';
  button.textContent = '?';
  button.ariaLabel = 'About ' + label;
  button.setAttribute('aria-expanded', 'false');
  button.setAttribute('aria-controls', 'hint');
  button.setAttribute('aria-description', text);
  const open = () => {
    hideHelp();
    activeHelp = button;
    button.setAttribute('aria-expanded', 'true');
    hint.textContent = text;
    hint.hidden = false;
    const r = button.getBoundingClientRect();
    hint.style.left = Math.max(10, Math.min(innerWidth - hint.offsetWidth - 10, r.left - 18)) + 'px';
    hint.style.top =
      (r.bottom + hint.offsetHeight + 18 < innerHeight ? r.bottom + 8 : r.top - hint.offsetHeight - 8) + 'px';
  };
  button.onpointerenter = (e) => {
    if (e.pointerType === 'mouse' && !pinned) open();
  };
  button.onpointerleave = (e) => {
    if (e.pointerType === 'mouse' && activeHelp === button && !pinned) hideHelp();
  };
  button.onclick = () => {
    if (activeHelp === button && pinned) return hideHelp();
    open();
    pinned = true;
  };
  button.onblur = () => {
    if (activeHelp === button) hideHelp();
  };
  if (host.closest('.stats')) host.firstChild.after(button);
  else host.append(button);
}
document.addEventListener('keydown', (e) => {
  if (e.key === 'Escape') hideHelp();
});
document.addEventListener('pointerdown', (e) => {
  if (e.target !== activeHelp) hideHelp();
});
window.addEventListener('scroll', hideHelp);
window.addEventListener('resize', hideHelp);

for (const label of form.querySelectorAll('label')) {
  const input = label.querySelector('select,input');
  const key = input.name || input.id;
  input.id ||= 'setting-' + key;
  const field = document.createElement('div');
  field.className = 'field';
  label.before(field);
  label.htmlFor = input.id;
  field.append(label, input);
  help(field, label.textContent, fields[key]);
}
const metrics = {
  state: 'The scene and state of the displayed frame. Editing settings affects the next frame.',
  resolution: 'Width and height of the displayed frame. Saving a PNG uses this resolution.',
  tiles: 'Tiles received by this browser out of all tiles in the frame. Each saved tile contains three bands.',
  rays: 'Actual rays in saved tiles across RGB, including shadow, reflected and transmitted rays. Compare with the primary rays estimated in settings.',
  time: 'Time from admission to the last saved tile or Stop, including queueing, child workflows and pauses.',
  remaining:
    'A sphere test checks whether one ray hits one sphere. More tests mean more geometry work on Trace, even if the ray count stays similar. Packet samples come from unfinished tiles. In flight counts tiles issued but not yet saved. The countdown includes pauses.',
  waitState:
    'Waiting counts current run.Wait calls. The table covers the frame, including retries and probes. Local includes submission and I/O. Its denominator is elapsed time × observed replicas × slots. Broker queues include replies across the demo. Only matching Run IDs identify workers. Freeze to inspect individual waits.',
  activityState:
    'Active shows the latest handler count. Peak is the most simultaneous handlers on that replica so far. Bar height is relative to its slots. Starts include rechecks and pixel probes. Scalar totals count individual arithmetic lanes. Freeze holds only this chart.',
  overlap:
    'Peak overlap of successful Trace handlers for the last tile shown. Durations include child waits. These bars measure elapsed time, not CPU usage.',
  bands:
    'Each band counts once for the worker that finished it. The bar shows the split of completed bands. Similar counts can hide different ray costs.',
};
for (const [id, text] of Object.entries(metrics)) {
  const el = $('#' + id);
  const host = el.closest('h2') || el.parentNode;
  help(host, host.firstChild.textContent.trim(), text);
}

const presets = {
  preview: { Level: 'bands', Width: 960, Size: 96, Samples: 4, Bounces: 8, Packet: 128, Window: 10, Seconds: 300 },
  lab: { Level: 'scalar', Width: 16, Size: 8, Samples: 1, Bounces: 3, Packet: 128, Window: 6, Seconds: 150 },
  atomic: { Level: 'scalar', Width: 4, Size: 2, Samples: 1, Bounces: 2, Packet: 1, Window: 2, Seconds: 150 },
  cinema: { Level: 'bands', Width: 1920, Size: 96, Samples: 24, Bounces: 8, Packet: 128, Window: 10, Seconds: 600 },
  stress: {
    Level: 'bands',
    Width: 7680,
    Size: 48,
    Samples: 512,
    Bounces: 20,
    Packet: 256,
    Window: 24,
    Seconds: 60,
  },
};
const levels = ['bands', 'mirror', 'vector', 'scalar'];
const fmt = (n) => n.toLocaleString('en-US');

function settings() {
  const s = {};
  for (const el of form.elements) {
    if (el.name) s[el.name] = el.type === 'number' || el.name === 'Width' ? Number(el.value) : el.value;
  }
  return s;
}

function configure(s) {
  for (const [key, value] of Object.entries(s)) {
    if (form.elements.namedItem(key)) form.elements.namedItem(key).value = value;
  }
  estimate();
}

function estimate() {
  const s = settings();
  $('#preset').value =
    Object.keys(presets).find((key) => Object.entries(presets[key]).every(([k, v]) => s[k] === v)) || 'custom';
  $('#presetNote').textContent = $('#preset').selectedOptions[0].dataset.note;
  $('#sceneNote').textContent = form.elements.Scene.selectedOptions[0].dataset.note;
  form.elements.Packet.disabled = s.Level === 'bands';
  const height = Math.floor((s.Width * 9) / 16);
  const tiles = Math.ceil(s.Width / s.Size) * Math.ceil(height / s.Size);
  const primary = s.Width * height * s.Samples * 3;
  const hot = primary > 1e9 || (s.Level !== 'bands' && primary > 10000) || (s.Level === 'scalar' && s.Packet === 1);
  $('#estimate').classList.toggle('hot', hot);
  form.elements.Size.setCustomValidity(tiles > 65536 ? 'Increase tile size to stay within 65,536 tiles.' : '');
  const tip = {
    bands: 'Trace computes each colour band locally.',
    mirror: 'Mirror handles directions and reflections for every ray.',
    vector: 'Each packet runs dot → factor → apply in order.',
    scalar:
      s.Packet === 1
        ? 'One call per scalar operation.'
        : 'Scalar batches arithmetic for up to ' + s.Packet + ' paths.',
  }[s.Level];
  $('#estimate').textContent =
    fmt(primary) +
    ' primary rays · ' +
    fmt(tiles) +
    ' tiles. ' +
    tip +
    (hot ? ' Heavy CPU or journal load. Stops after ' + s.Seconds + ' s.' : '');
}

form.oninput = (event) => {
  if (event.target.id !== 'preset') estimate();
};
$('#preset').onchange = (event) => {
  const preset = presets[event.target.value];
  if (preset) configure(preset);
};

function workload(f) {
  const el = $('#flow');
  el.replaceChildren();
  for (const level of levels) {
    if (el.childNodes.length) el.append('→');
    const name = document.createElement('span');
    name.textContent = level[0].toUpperCase() + level.slice(1);
    name.classList.toggle('on', levels.indexOf(level) <= levels.indexOf(f.Level));
    el.append(name);
  }
}

function begin(f) {
  cursor = rays = 0;
  totals = { Units: 0, Reflections: 0, Scalars: 0, Tests: 0, Packets: 0, VectorCalls: 0, ScalarCalls: 0 };
  timeline();
  capacity();
  tiles.clear();
  workers.clear();
  for (const id of activeTrace) worker(id).live = true;
  canvas.width = f.Width;
  canvas.height = (f.Width * 9) / 16;
  $('#loading').hidden = false;
  $('#resolution').textContent = canvas.width + ' × ' + canvas.height;
  $('#scene').textContent = f.Scene[0].toUpperCase() + f.Scene.slice(1);
  canvas.classList.toggle('tiny', f.Width < 512);
  configure(f);
  workload(f);
  distribution();
  $('dialog').close();
}

function worker(id) {
  if (!workers.has(id)) {
    const colour = colours[workers.size % colours.length];
    workers.set(id, {
      colour,
      rgb: colour
        .slice(1)
        .match(/../g)
        .map((n) => parseInt(n, 16)),
      count: 0,
    });
  }
  return workers.get(id);
}

function gradient(t) {
  const z = Math.min(1, Math.max(0, t)) * (heat.length - 1);
  const i = Math.min(Math.floor(z), heat.length - 2);
  return heat[i].map((v, c) => v + (heat[i + 1][c] - v) * (z - i));
}

function paint(t) {
  const w = Math.min(t.Size, canvas.width - t.left),
    h = Math.min(t.Size, canvas.height - t.top);
  const img = ctx.createImageData(w, h);
  const slow = gradient(Math.max(...t.Bands.map((b) => b.Micros)) / 250000);
  const ids = t.Bands.map((b) => worker(b.Worker).rgb);
  for (let i = 0; i < w * h; i++) {
    const j = i * 5;
    let rgb;
    switch (view) {
      case 'Beauty':
        rgb = t.bytes.subarray(j, j + 3);
        break;
      case 'Rays':
        rgb = gradient((t.bytes[j + 4] - 1) / 23);
        break;
      case 'Depth':
        rgb = gradient(t.bytes[j + 3] / t.Bounces);
        break;
      case 'Time':
        rgb = slow;
        break;
      case 'Workers':
        rgb = ids[Math.floor(((i % w) * 3) / w)];
        break;
    }
    img.data.set(rgb, 4 * i);
    img.data[4 * i + 3] = 255;
  }
  ctx.putImageData(img, t.left, t.top);
  if (view === 'Workers' || view === 'Time') {
    ctx.strokeStyle = '#11111a88';
    ctx.strokeRect(t.left, t.top, w, h);
  }
}

// Successful attempts are timestamped on the same Docker host.
function timeline(tile) {
  const plot = $('#timing');
  plot.replaceChildren();
  $('#overlap').textContent = '';
  $('#timingNote').textContent = 'Camera sends three independent bands to Trace. Film waits for all three.';
  if (!tile?.Bands.every((b) => b.StartedMicros)) return;
  const bands = tile.Bands;
  const first = Math.min(...bands.map((b) => b.StartedMicros));
  const span = Math.max(...bands.map((b) => b.StartedMicros + b.Micros)) - first || 1;
  let peak = 0;
  for (const [i, b] of bands.entries()) {
    const start = b.StartedMicros;
    const simultaneous = bands.filter(
      (other) => other.StartedMicros <= start && start < other.StartedMicros + other.Micros
    ).length;
    peak = Math.max(peak, simultaneous);
    const row = document.createElement('div');
    row.innerHTML = '<b></b><code></code><div><i></i></div><span></span>';
    row.querySelector('b').textContent = 'RGB'[i];
    row.querySelector('code').textContent = b.Worker.slice(0, 8);
    const bar = row.querySelector('i');
    bar.style.left = (100 * (start - first)) / span + '%';
    bar.style.width = (100 * b.Micros) / span + '%';
    row.querySelector('span').textContent = (b.Micros / 1000).toFixed(2) + ' ms';
    row.title = 'Starts ' + ((start - first) / 1000).toFixed(2) + ' ms after the first band';
    plot.append(row);
  }
  $('#overlap').textContent = 'Tile ' + (tile.Index + 1) + ' · ' + peak + ' of 3 concurrent';
  $('#timingNote').textContent =
    'Camera → RGB in parallel → Film. Bars share a ' +
    (span / 1000).toFixed(2) +
    ' ms timeline. Overlap includes waits for child runs.';
}

function capacity() {
  if (!frame?.Slots) return;
  const slots = frame.Slots.trace - (frame.Level === 'bands' ? 0 : 1);
  const limit = Math.min(frame.Window, frame.Total);
  const max = Math.min(limit * 3, activeTrace.length * slots);
  $('#capacity').textContent =
    limit +
    ' active tile' +
    (limit === 1 ? '' : 's') +
    ' × 3 colours → up to ' +
    max +
    ' concurrent bands on ' +
    activeTrace.length +
    ' Trace replica' +
    (activeTrace.length === 1 ? '' : 's') +
    '.' +
    (frame.Level === 'bands' ? '' : ' Each reserves one slot for child runs.');
  for (const role of Object.keys(roles)) {
    const row = $('#' + role);
    const replicas = Number(row.querySelector('.step span').textContent);
    row.querySelector('.slots').textContent = replicas * frame.Slots[role];
    row.querySelector('.slots').title =
      replicas + (replicas === 1 ? ' replica × ' : ' replicas × ') + frame.Slots[role] + ' slots per replica';
    row.classList.toggle('unused', levels.indexOf(role) > levels.indexOf(frame.Level));
  }
}

let totals = {};
function distribution() {
  $('#shares').replaceChildren();
  $('#workers').replaceChildren();
  const n = tiles.size;
  const counts = {
    caller: n,
    camera: n,
    trace: n * 3,
    mirror: totals.Packets || 0,
    vector: totals.VectorCalls || 0,
    scalar: totals.ScalarCalls || 0,
    film: n,
  };
  const { Units: units = 0, Reflections: reflections = 0, Scalars: scalars = 0, Tests: tests = 0 } = totals;
  $('#intersections').textContent = fmt(tests) + ' ray–sphere tests in saved tiles';
  $('#operations').textContent =
    frame?.Level === 'bands'
      ? 'Per-band tracing · math runs on Trace workers'
      : fmt(units) +
        ' / ' +
        fmt(rays) +
        ' rays distributed · ' +
        fmt(reflections) +
        ' reflections · ' +
        fmt(scalars) +
        ' scalar operations';
  for (const [role, count] of Object.entries(counts)) {
    const el = $('#' + role + ' small');
    el.textContent = count < 100000 ? fmt(count) : Intl.NumberFormat('en', { notation: 'compact' }).format(count);
    el.title = fmt(count) + ' completed calls in displayed tiles, excluding repeats';
  }
  $('#bands').textContent = counts.trace.toLocaleString() + ' bands';
  for (const [name, w] of workers) {
    if (!w.count && !w.live) continue;
    const part = document.createElement('div');
    part.style.background = w.colour;
    part.style.flex = w.count;
    if (w.count) $('#shares').append(part);
    const key = document.createElement('span'),
      dot = document.createElement('i');
    dot.style.background = w.colour;
    key.append(dot, name.slice(0, 8) + ' · ' + w.count);
    $('#workers').append(key);
  }
}

async function refresh() {
  let delay = 900;
  try {
    const f = await api('frame?live=1&frame=' + (frame?.Frame || 0) + '&after=' + cursor);
    const changed = f.Frame !== frame?.Frame;
    frame = f;
    if (changed) begin(f);
    activity(f, instances);
    for (const t of f.Tiles || []) {
      if (t.Ordinal !== cursor + 1 || t.Frame !== f.Frame) throw new Error('Frame changed');
      const cols = Math.ceil(t.Width / t.Size);
      t.left = (t.Index % cols) * t.Size;
      t.top = Math.floor(t.Index / cols) * t.Size;
      t.bytes = Uint8Array.from(atob(t.Pixels), (c) => c.charCodeAt(0));
      delete t.Pixels;
      for (const b of t.Bands) {
        worker(b.Worker).count++;
        rays += b.Rays;
        for (const k of Object.keys(totals)) totals[k] += b[k] || 0;
      }
      tiles.set(t.Index, t);
      paint(t);
      cursor++;
    }
    if (f.Tiles?.length) {
      distribution();
      timeline(f.Tiles.at(-1));
    }
    const done = cursor === f.Total;
    $('#state').textContent = done
      ? 'Complete'
      : f.Stopped
        ? 'Stopped'
        : f.Problem
          ? 'Interrupted'
          : f.Paused
            ? 'Paused'
            : 'Rendering';
    $('#bar').style.width = (100 * cursor) / f.Total + '%';
    $('#tiles').textContent = cursor + ' / ' + f.Total;
    $('#rays').textContent = rays.toLocaleString('en-US');
    const end = f.Finished === f.Total || f.Stopped ? f.Updated : Date.now();
    $('#time').textContent = (Math.max(0, end - f.Started) / 1000).toFixed(2) + ' s';
    $('#loading').hidden = cursor > 0;
    $('#loading').textContent = f.Stopped
      ? 'Stopped before the first tile'
      : f.Paused
        ? 'Paused'
        : 'Waiting for the first tile…';
    $('#remaining').textContent = done
      ? 'All tiles saved'
      : f.Stopped
        ? 'Stopped'
        : (f.PendingPackets ? fmt(f.PendingPackets) + ' packets · ' : '') +
          (f.Issued - f.Finished) +
          ' in flight · ' +
          Math.max(0, Math.ceil((f.Until - Date.now()) / 1000)) +
          ' s left';
    $('#save').disabled = !done;
    $('#render').disabled = false;
    $('#stop').hidden = $('#pause').hidden = f.Stopped || f.Finished === f.Total;
    $('#pause').textContent = f.Paused ? 'Resume' : 'Pause';
    if (f.Problem) warn(f.Problem);
    if ((!done && !f.Stopped && (!f.Paused || f.Issued !== f.Finished)) || $('dialog').open) delay = 200;
    if (cursor < f.Finished) delay = 0;
  } catch (err) {
    $('#state').textContent = 'Reconnecting';
  } finally {
    setTimeout(refresh, delay);
  }
}

function choose(mode) {
  view = mode;
  $('#legend').textContent = legends[mode];
  for (const button of document.querySelectorAll('[data-view]')) {
    button.setAttribute('aria-pressed', button.dataset.view === mode);
  }
  for (const tile of tiles.values()) paint(tile);
}
for (const button of document.querySelectorAll('[data-view]')) button.onclick = () => choose(button.dataset.view);

form.onsubmit = async (event) => {
  event.preventDefault();
  const input = settings();
  try {
    await api('reset', input);
    $('#render').disabled = true;
    $('#save').disabled = true;
    $('#state').textContent = 'Starting';
  } catch (err) {
    warn(err.message);
  }
};
$('#stop').onclick = async () => {
  try {
    await api('stop', { Frame: frame.Frame });
  } catch (err) {
    warn(err.message);
  }
};
$('#pause').onclick = async () => {
  try {
    await api(frame.Paused ? 'run' : 'pause', {});
  } catch (err) {
    warn(err.message);
  }
};
$('#save').onclick = () => {
  const a = document.createElement('a');
  a.download = 'prism-' + frame.Scene + '-' + view.toLowerCase() + '.png';
  a.href = canvas.toDataURL();
  a.click();
};
$('#expand').onclick = () => $('#screen').requestFullscreen();

const columnNotes = [
  'Completed calls in the tiles shown. Retries and separate pixel probes are excluded. Hover a count for the exact value.',
  'Total configured concurrency for this group. Slots can also be occupied by dispatch or waiting on another service.',
  'Running instances of the service. Change the count from 1 to 8. Replicas share the same queue and compete for tasks.',
];
document
  .querySelectorAll('.columns span:not(:first-child)')
  .forEach((el, i) => help(el, el.textContent, columnNotes[i]));
const tree = { caller: 0, camera: 1, trace: 2, mirror: 3, vector: 4, scalar: 5, film: 2 };
for (const [role, level] of Object.entries(tree)) {
  const row = document.createElement('div');
  row.className = 'role';
  row.style.setProperty('--indent', level * 4 + 'px');
  row.innerHTML =
    '<div class="roleName"><i></i>' +
    role[0].toUpperCase() +
    role.slice(1) +
    '</div><small></small><small class="slots">–</small><div class="step"><button>−</button><span>·</span><button>+</button></div>';
  row.id = role;
  row.querySelector('i').style.background = colours[level];
  row.querySelectorAll('button').forEach((b, i) => {
    b.ariaLabel = (i ? 'Add ' : 'Remove ') + role;
    b.disabled = true;
    b.onclick = async () => {
      scaling = true;
      document.querySelectorAll('.step button').forEach((el) => (el.disabled = true));
      try {
        showCluster(
          await api('scale', { role, count: Number(row.querySelector('span').textContent) + (i ? 1 : -1) })
        );
      } catch {
        warn('Could not scale ' + role);
      } finally {
        scaling = false;
      }
    };
  });
  help(row.querySelector('.roleName'), role, roles[role]);
  $('#roles').append(row);
}

function showCluster(nodes) {
  instances = nodes;
  activity(frame, instances);
  let count = 0;
  for (const [role, ids] of Object.entries(nodes)) {
    const row = $('#' + role),
      buttons = row.querySelectorAll('.step button');
    row.querySelector('.step span').title = ids.join(', ');
    row.querySelector('span').textContent = ids.length;
    buttons[0].disabled = ids.length <= 1;
    buttons[1].disabled = ids.length >= 8;
    count += ids.length;
  }
  for (const w of workers.values()) w.live = false;
  activeTrace = nodes.trace;
  capacity();
  for (const id of activeTrace) worker(id).live = true;
  distribution();
  $('#count').textContent = count + ' instances';
  const ready = Object.values(nodes).every((ids) => ids.length);
  $('#live').textContent = ready ? 'Cluster online' : 'Degraded';
  $('#live').className = ready ? 'ok' : '';
}
async function discover() {
  try {
    const nodes = await api('cluster');
    if (!scaling) showCluster(nodes);
  } catch {
    $('#live').textContent = 'Disconnected';
    $('#live').className = '';
  }
  setTimeout(discover, 3000);
}

function pixel(e) {
  const b = canvas.getBoundingClientRect();
  const x = Math.max(0, Math.min(canvas.width - 1, Math.floor(((e.clientX - b.left) * canvas.width) / b.width)));
  const y = Math.min(canvas.height - 1, Math.floor(((e.clientY - b.top) * canvas.height) / b.height));
  return { x, y };
}
canvas.onpointermove = (e) => {
  if (!frame) return;
  const { x, y } = pixel(e),
    size = frame.Size;
  const t = tiles.get(Math.floor(y / size) * Math.ceil(frame.Width / size) + Math.floor(x / size));
  $('#cursor').hidden = false;
  $('#cursor').textContent =
    x + ', ' + y + '  ·  ' + (t ? 'Tile ' + (t.Index + 1) + '  ·  ' + t.Run.slice(0, 9) : 'Pending');
};
canvas.onpointerleave = () => ($('#cursor').hidden = true);
canvas.onclick = (e) => inspect(pixel(e));
canvas.onkeydown = (e) => {
  if (e.key === 'Enter') inspect({ x: Math.floor(canvas.width / 2), y: Math.floor(canvas.height / 2) });
};
$('#close').onclick = () => $('dialog').close();

function runKey(id) {
  const b = document.createElement('button');
  b.textContent = id.slice(0, 9);
  b.title = 'Copy Run ID · ' + id;
  b.onclick = async () => {
    try {
      await navigator.clipboard.writeText(id);
      b.textContent = 'Copied';
    } catch {
      warn(id);
    }
  };
  return b;
}

async function inspect({ x, y }) {
  if (!frame) return;
  if (frame.Stopped && view !== 'Workers') return warn('Start a new frame to trace a pixel.');
  if (document.fullscreenElement) await document.exitFullscreen();
  const index = Math.floor(y / frame.Size) * Math.ceil(frame.Width / frame.Size) + Math.floor(x / frame.Size);
  const original = view === 'Workers' && tiles.get(index);
  if (view === 'Workers' && !original) return warn('This tile is still pending.');
  const target = $('#detail'),
    dialog = $('dialog');
  const body = document.createElement('div');
  target.replaceChildren(body);
  body.textContent = 'Tracing the first RGB sample of pixel (' + x + ', ' + y + ') through the cluster…';
  dialog.showModal();
  const line = (tag, ...items) => {
    const row = document.createElement(tag);
    row.append(...items);
    body.append(row);
    return row;
  };
  try {
    const query = { Frame: frame.Frame, X: x, Y: y };
    let t = original;
    while (!t) {
      if (!dialog.open || !body.isConnected) return;
      t = await api('probe', query);
    }
    body.replaceChildren();
    const w = original ? Math.min(t.Size, canvas.width - t.left) : 1;
    const offset = original ? ((y - t.top) * w + x - t.left) * 5 : 0;
    const rgb = original
      ? t.bytes.slice(offset, offset + 3)
      : Array.from(atob(t.Pixels).slice(0, 3), (c) => c.charCodeAt(0));
    const swatch = document.createElement('i');
    swatch.style.background = 'rgb(' + rgb.join(',') + ')';
    line(
      'div',
      swatch,
      (original ? 'Pixel (' : 'First sample (') + x + ', ' + y + ')  ·  RGB ' + rgb.join(' / ') + '  ·  Run ',
      runKey(t.Run)
    );
    if (original) line('div', 'Original tile ' + (t.Index + 1) + ' · timings cover the whole tile.');
    line('h3', 'Camera → Trace → Film');
    line('div', t.Camera + '  ·  Exposure ', runKey(t.Exposure), '  ·  Film ' + t.Film);
    for (const [c, b] of t.Bands.entries()) {
      line(
        'div',
        'RGB'[c] +
          '  ·  ' +
          b.Worker +
          '  ·  ' +
          b.Rays +
          ' rays  ·  ' +
          (b.Micros / 1000).toFixed(2) +
          ' ms  ·  attempt ' +
          b.Attempt
      );
    }
    const r = t.Ray;
    if (!r) {
      line(
        'p',
        original && t.Level === 'bands'
          ? 'Use Mirror, Vector or Scalar to record the tile centre’s first reflection.'
          : 'The first green ray reached the sky without reflecting.'
      );
      return;
    }
    line('h3', levels.slice(1, levels.indexOf(t.Level) + 1).join(' → '));
    line(
      'div',
      r.Mirror + '  ·  Bounce ',
      runKey(r.MirrorRun),
      ...(r.VectorRun ? ['  ·  Vectors ', runKey(r.VectorRun)] : [])
    );
    const num = (v) => Number(v.toPrecision(6)).toString();
    for (const name of ['Incident', 'Normal', 'Out'])
      line(
        'div',
        name + '  ·  ',
        Object.assign(document.createElement('code'), { textContent: r[name].map(num).join('   ') })
      );
    line(
      'p',
      original ? 'Tile centre' : 'First green sample',
      '  ·  R = D − 2(D · N)N  ·  Click a run to copy its ID.'
    );
    for (const stage of r.Stages || []) {
      if (!stage.Batches) {
        line('div', stage.Name + ' · ' + stage.Worker);
        continue;
      }
      const section = line('details');
      section.open = stage.Name === 'dot';
      const summary = document.createElement('summary');
      summary.textContent = stage.Name + '  ·  ' + stage.Worker;
      section.append(summary);
      for (const batch of stage.Batches) {
        for (const v of batch.Results) {
          const row = document.createElement('div');
          row.append(
            runKey(batch.Run),
            Object.assign(document.createElement('code'), {
              textContent:
                v.Worker.slice(0, 8) + '  ·  ' + num(v.A) + ' ' + v.Op + ' ' + num(v.B) + ' = ' + num(v.Value),
            })
          );
          section.append(row);
        }
      }
    }
  } catch (err) {
    body.textContent = err.message + '. Click the pixel to retry.';
  }
}

choose('Beauty');
discover();
refresh();
