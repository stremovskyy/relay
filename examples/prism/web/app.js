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
  Beauty: 'Click a pixel to follow its first green ray down to scalar arithmetic.',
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
  if (response.status !== 204) return response.json();
}

let dismiss;
function warn(message) {
  $('#error').textContent = message;
  $('#error').hidden = false;
  clearTimeout(dismiss);
  dismiss = setTimeout(() => ($('#error').hidden = true), 5000);
}

function begin(f) {
  cursor = rays = 0;
  tiles.clear();
  workers.clear();
  for (const id of activeTrace) worker(id).live = true;
  canvas.width = f.Width;
  canvas.height = (f.Width * 9) / 16;
  $('#loading').hidden = false;
  $('#resolution').textContent = canvas.width + ' × ' + canvas.height;
  $('#scene').textContent = f.Scene[0].toUpperCase() + f.Scene.slice(1);
  for (const input of form.elements) {
    if (!input.name) continue;
    if (input.type === 'checkbox') input.checked = f[input.name];
    else input.value = f[input.name];
  }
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

function distribution() {
  $('#shares').replaceChildren();
  $('#workers').replaceChildren();
  const n = tiles.size;
  const counts = { caller: n, camera: n, trace: 0, mirror: 0, vector: 0, scalar: 0, film: n };
  for (const tile of tiles.values()) {
    counts.trace += tile.Bands.length;
    if (!tile.Ray) continue;
    counts.mirror++;
    for (const stage of tile.Ray.Stages) {
      counts.vector++;
      for (const batch of stage.Batches) counts.scalar += batch.Results.length;
    }
  }
  for (const [role, count] of Object.entries(counts)) {
    const el = $('#' + role + ' small');
    el.textContent = count.toLocaleString();
    el.title = 'Completed operations in displayed tiles, excluding repeats';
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
    const f = await api('frame?frame=' + (frame?.Frame || 0) + '&after=' + cursor);
    if (f.Frame !== frame?.Frame) begin(f);
    frame = f;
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
      }
      tiles.set(t.Index, t);
      paint(t);
      cursor++;
    }
    if (f.Tiles) distribution();
    const done = cursor === f.Total;
    $('#state').textContent = f.Problem ? 'Interrupted' : done ? 'Complete' : f.Paused ? 'Paused' : 'Rendering';
    $('#bar').style.width = (100 * cursor) / f.Total + '%';
    $('#tiles').textContent = cursor + ' / ' + f.Total;
    $('#rays').textContent = rays.toLocaleString('en-US');
    const end = f.Finished === f.Total ? f.Updated : Date.now();
    $('#time').textContent = (Math.max(0, end - f.Started) / 1000).toFixed(2) + ' s';
    $('#loading').hidden = cursor > 0;
    $('#save').disabled = !done;
    $('#render').disabled = false;
    $('#pause').hidden = f.Finished === f.Total;
    $('#pause').textContent = f.Paused ? 'Resume' : 'Pause';
    if (f.Problem) warn(f.Problem);
    if (!done && !f.Paused) delay = 200;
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
  const settings = Object.fromEntries(new FormData(form));
  for (const field of ['Width', 'Size', 'Samples', 'Bounces']) settings[field] = Number(settings[field]);
  settings.Deep = form.elements.Deep.checked;
  try {
    await api('reset', settings);
    $('#render').disabled = true;
    $('#save').disabled = true;
    $('#state').textContent = 'Starting';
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

const tree = { caller: 0, camera: 1, trace: 2, mirror: 3, vector: 4, scalar: 5, film: 2 };
for (const [role, level] of Object.entries(tree)) {
  const row = document.createElement('div');
  row.className = 'role';
  row.style.setProperty('--indent', level * 8 + 'px');
  row.innerHTML =
    '<i></i>' +
    role[0].toUpperCase() +
    role.slice(1) +
    '<small></small><div class="step"><button>−</button><span>·</span><button>+</button></div>';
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
  $('#roles').append(row);
}

function showCluster(nodes) {
  let count = 0;
  for (const [role, ids] of Object.entries(nodes)) {
    const row = $('#' + role),
      buttons = row.querySelectorAll('button');
    row.title = ids.join(', ');
    row.querySelector('span').textContent = ids.length;
    buttons[0].disabled = ids.length <= 1;
    buttons[1].disabled = ids.length >= 8;
    count += ids.length;
  }
  for (const w of workers.values()) w.live = false;
  activeTrace = nodes.trace;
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
  const x = Math.min(canvas.width - 1, Math.floor(((e.clientX - b.left) * canvas.width) / b.width));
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
  if (e.key === 'Enter') inspect({ x: canvas.width / 2, y: canvas.height / 2 });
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
  if (document.fullscreenElement) await document.exitFullscreen();
  const index = Math.floor(y / frame.Size) * Math.ceil(frame.Width / frame.Size) + Math.floor(x / frame.Size);
  const original = view === 'Workers' && tiles.get(index);
  if (view === 'Workers' && !original) return warn('This tile is still pending.');
  const target = $('#detail'),
    dialog = $('dialog');
  const body = document.createElement('div');
  target.replaceChildren(body);
  body.textContent = 'Tracing pixel (' + x + ', ' + y + ') through the cluster…';
  dialog.showModal();
  const line = (tag, ...items) => {
    const row = document.createElement(tag);
    row.append(...items);
    body.append(row);
    return row;
  };
  try {
    const t = original || (await api('probe', { Frame: frame.Frame, X: x, Y: y }));
    body.replaceChildren();
    const w = original ? Math.min(t.Size, canvas.width - t.left) : 1;
    const offset = original ? ((y - t.top) * w + x - t.left) * 5 : 0;
    const rgb = original
      ? t.bytes.slice(offset, offset + 3)
      : Array.from(atob(t.Pixels).slice(0, 3), (c) => c.charCodeAt(0));
    const swatch = document.createElement('i');
    swatch.style.background = 'rgb(' + rgb.join(',') + ')';
    line('div', swatch, 'Pixel (' + x + ', ' + y + ')  ·  RGB ' + rgb.join(' / ') + '  ·  Run ', runKey(t.Run));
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
        original && !t.Deep
          ? 'Enable Deep trace to distribute the centre ray of each tile.'
          : 'The first green ray reached the sky without reflecting.'
      );
      return;
    }
    line('h3', 'Mirror → Vector → Scalar');
    line('div', r.Mirror + '  ·  Bounce ', runKey(r.MirrorRun), '  ·  Vectors ', runKey(r.VectorRun));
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
    for (const stage of r.Stages) {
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
