// Each results belong to this program. Reports belong to the whole stack.
// Never estimate one from the other, even when only one browser is open.
const $ = id => document.getElementById(id);
const fmt = n => n.toLocaleString('en-US');
const rows = new Map();
const results = new Map();
export const replicas = new Map();

function size(bytes) {
  if (bytes < 1024) return fmt(bytes) + ' B';
  if (bytes < 1048576) return (bytes / 1024).toFixed(1) + ' KiB';
  return (bytes / 1048576).toFixed(2) + ' MiB';
}

function rowFor(service, worker) {
  const key = service + '/' + worker;
  if (rows.has(key)) return rows.get(key);
  const row = $('nodes').insertRow();
  row.innerHTML = '<th scope="row"></th><td></td><td></td><td><meter min="0" max="1"></meter><span></span></td><td>—</td><td>—</td><td>—</td><td>—</td>';
  row.cells[0].textContent = service.toUpperCase();
  row.cells[1].textContent = worker;
  if (service === 'cpu') {
    row.className = 'coordinator';
    row.cells[2].textContent = row.cells[3].textContent = '—';
    $('nodes').prepend(row);
  } else {
    // Keep replicas together when Docker adds a new container.
    for (const sibling of $('nodes').rows) {
      if (sibling.className !== 'coordinator' && sibling.cells[0].textContent > service.toUpperCase()) {
        sibling.before(row);
        break;
      }
    }
  }
  rows.set(key, row);
  return row;
}

export function record(batch) {
  for (const [id,n] of Object.entries(batch.Workers)) {
    const row = rowFor(batch.Gate.toLowerCase(), id);
    results.set(row, (results.get(row) || 0) + n);
  }
}

export function breakdown(count) {
  if (!count) results.clear();
  $('workers').textContent = results.size;
  for (const row of rows.values()) {
    if (row.className === 'coordinator') continue;
    const n = results.get(row) || 0;
    const share = count ? n / count : 0;
    row.cells[2].textContent = fmt(n);
    row.cells[3].firstChild.value = share;
    row.cells[3].lastChild.textContent = n && share < .001 ? '<0.1%' : (share * 100).toFixed(1) + '%';
  }
}

export async function refresh() {
  try {
    const response = await fetch('/api/cluster');
    if (!response.ok) throw new Error();
    const nodes = await response.json();
    const workers = nodes.filter(n => n.Service !== 'cpu' && n.Recent);
    replicas.clear();
    for (const gate of $('gates').children) {
      const ids = workers.filter(n => n.Service.toUpperCase() === gate.id).map(n => n.Worker);
      replicas.set(gate.id, ids);
      gate.querySelector('em').textContent = '×' + ids.length;
    }
    $('online').textContent = workers.length + ' workers reporting';
    const missing = [...replicas.keys()].filter(g => !replicas.get(g).length);
    $('online').classList.toggle('live', !missing.length);
    $('heartbeat').textContent = missing.length ? 'Waiting for ' + missing.join(', ') : 'All 10 gate services reporting';
    for (const row of rows.values()) row.dataset.recent = 'false';
    for (const n of nodes) {
      const row = rowFor(n.Service, n.Worker);
      row.dataset.recent = n.Recent;
      row.cells[0].title = 'Last report at ' + new Date(n.Seen).toLocaleTimeString();
      row.cells[4].textContent = fmt(n.Attempts);
      row.cells[5].textContent = fmt(n.Retries);
      row.cells[6].textContent = fmt(n.Published);
      row.cells[7].textContent = size(n.Bytes);
      row.cells[7].title = fmt(n.Bytes) + ' bytes';
    }
    for (const key of ['Attempts','Retries','Published','Bytes']) {
      const total = nodes.reduce((sum,n) => sum + n[key], 0);
      $(key.toLowerCase()).textContent = !nodes.length ? '—' : key === 'Bytes' ? size(total) : fmt(total);
    }
    breakdown([...results.values()].reduce((a,b) => a+b, 0));
  } catch {
    replicas.clear();
    for (const gate of $('gates').children) gate.querySelector('em').textContent = '—';
    $('heartbeat').textContent = 'Reports unavailable · showing last known totals';
    $('online').textContent = 'Reports unavailable';
    $('online').classList.remove('live');
    for (const row of rows.values()) row.removeAttribute('data-recent');
  }
}

export async function watch(onUpdate) {
  await refresh();
  onUpdate();
  setTimeout(() => watch(onUpdate), document.hidden ? 5000 : 1000);
}
