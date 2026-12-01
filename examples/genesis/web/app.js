import { display, home, magnify, palette, tint } from './scene.js'

const $ = (id) => document.getElementById(id)
const format = (n) => n.toLocaleString('en-US')
let current,
  cluster,
  coloring = false,
  busy = false,
  scaling = false,
  timer
const roles = ['caller', 'tree', 'gravity']

async function api(action, body) {
  const options = body
    ? { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) }
    : {}
  const res = await fetch('/api/' + action, options)
  if (!res.ok) throw new Error(res.status === 400 && action === 'reset' ? (await res.text()).trim() : action + ' failed (' + res.status + ')')
  return res.status === 204 ? null : res.json()
}

function notice(text) {
  clearTimeout(timer)
  $('notice').textContent = text
  timer = setTimeout(() => ($('notice').textContent = ''), 3500)
}

function distribution() {
  if (!current || !cluster) return
  const ids = [...new Set([...cluster.gravity, ...(current.workers || [])])]
  const map = new Map(ids.map((id, i) => [id, palette[i % palette.length]]))
  tint(coloring ? map : null)
  $('legend').replaceChildren()
  $('bar').replaceChildren()
  const n = current.count
  for (const [id, color] of map) {
    let count = 0,
      blocks = 0
    current.workers?.forEach((owner, i) => {
      if (owner === id) {
        blocks++
        count += Math.min(n - i * current.block, current.block)
      }
    })
    const part = document.createElement('i')
    part.style.background = color
    part.style.flex = count
    if (count) $('bar').append(part)
    const line = document.createElement('div')
    line.title = id
    const dot = document.createElement('i'),
      value = document.createElement('span')
    dot.style.background = color
    value.textContent = blocks + (blocks === 1 ? ' block · ' : ' blocks · ') + format(count) + ' stars'
    line.append(dot, id.slice(0, 8) + (cluster.gravity.includes(id) ? '' : ' (offline)'), value)
    $('legend').append(line)
  }
}
function controls() {
  if (!current) return
  const active = current.target > current.step
  $('phase').textContent = current.completed
    ? format(current.completed) + ' / ' + format(current.count)
    : active ? 'Running' : current.started ? 'Finishing' : 'Paused'
  $('phase').parentElement.classList.toggle('live', active)
  $('toggle')
    .querySelector('use')
    .setAttribute('href', active ? '#pause' : '#play')
  $('toggle').querySelector('span').textContent = active ? 'Pause' : 'Run simulation'
  $('toggle').disabled = busy
  $('next').disabled = active || busy || !!current.started
  const count = $('count').valueAsNumber, block = $('block').valueAsNumber
  const valid = $('count').validity.valid && $('block').validity.valid && block <= count
  $('resetBtn').disabled = $('apply').disabled = busy || !valid
  $('apply').hidden = count === current.count && block === current.block
  $('plan').textContent = valid
    ? format(Math.ceil(count / block)) + (count === block ? ' block per step' : ' blocks per step')
    : 'Use whole numbers from 1 up to the star count.'
}
function update(f) {
  const reset = f.session !== current?.session
  const changed = reset || f.step !== current.step
  current = f
  if (reset) {
    $('count').value = f.count
    $('block').value = f.block
    home()
  }
  if (changed) {
    display(f)
    $('tick').textContent = 'Step ' + format(f.step)
    $('stars').textContent = format(f.count) + ' stars' + (f.count > f.positions.length ? ' · ' + format(f.positions.length) + ' shown' : '')
    $('duration').textContent = f.ms ? format(f.ms) + ' ms' : '—'
    $('blocks').textContent = f.workers?.length || '—'
    $('cells').textContent = f.nodes ? format(f.nodes) : '—'
    $('terms').textContent = f.interactions ? format(f.interactions) : '—'
    const pairs = f.count * (f.count - 1)
    $('terms').title = 'Direct sum: ' + format(pairs) + ' · Barnes–Hut θ = ' + f.theta
    $('runID').querySelector('span').textContent = f.run?.slice(0, 10) || '—'
    $('runID').title = f.run ? 'Copy ' + f.run : 'Waiting for first step'
    distribution()
  }
  controls()
}
let generation = 0
async function poll() {
  const g = generation
  try {
    const seen = current ? '?seen=' + current.session + '/' + current.step : ''
    const f = await api('frame' + seen)
    if (g === generation) update(f.positions ? f : { ...current, ...f })
    $('status').classList.add('online')
    $('status').querySelector('span').textContent = 'Cluster online'
  } catch {
    $('status').classList.remove('online')
    $('status').querySelector('span').textContent = 'Reconnecting'
  }
  setTimeout(poll, current?.target > current?.step || current?.started ? 85 : 850)
}
async function command(action) {
  if (busy || !current) return
  generation++
  busy = true
  controls()
  try {
    await api(action, action === 'reset' ? { count: +$('count').value, block: +$('block').value } : {})
    update(await api('frame'))
  } catch (e) {
    notice(e.message)
  } finally {
    generation++
    busy = false
    controls()
  }
}

function replicas(data) {
  cluster = data
  $('nodes').textContent = roles.reduce((sum, role) => sum + data[role].length, 0) + ' instances'
  for (const role of roles) {
    const size = data[role].length
    const controls = $(role)
    controls.querySelector('span').textContent = size
    controls.firstChild.disabled = scaling || size <= 1
    controls.lastChild.disabled = scaling || size >= 8
  }
  distribution()
}
async function scale(role, delta) {
  if (scaling || !cluster) return
  scaling = true
  replicas(cluster)
  notice('Scaling ' + role + '…')
  try {
    cluster = await api('scale', { role, count: cluster[role].length + delta })
    notice(role + ' · ' + cluster[role].length + ' running')
  } catch (e) {
    notice(e.message)
  } finally {
    scaling = false
    replicas(cluster)
  }
}
async function discover() {
  try {
    const data = await api('cluster')
    if (!scaling && JSON.stringify(data) !== JSON.stringify(cluster)) replicas(data)
  } catch {
    notice('Cluster information unavailable')
  }
  setTimeout(discover, 3000)
}
for (const role of roles) {
  const group = $(role)
  for (const delta of [-1, 1]) {
    const button = document.createElement('button')
    button.disabled = true
    button.setAttribute('aria-label', (delta < 0 ? 'Remove ' : 'Add ') + role + ' instance')
    button.innerHTML = '<svg><use href="#' + (delta < 0 ? 'minus' : 'plus') + '"/></svg>'
    button.onclick = () => scale(role, delta)
    group.append(button)
    if (delta === -1) group.append(document.createElement('span'))
  }
}
$('toggle').onclick = () => command(current.target > current.step ? 'pause' : 'run')
$('next').onclick = () => command('step')
$('resetBtn').onclick = $('apply').onclick = () => command('reset')
$('count').oninput = $('block').oninput = controls
$('out').onclick = () => magnify(1 / 1.2)
$('in').onclick = () => magnify(1.2)
$('home').onclick = home
$('help').onclick = () => $('guide').showModal()
$('runID').onclick = async () => {
  if (!current?.run) return
  try {
    await navigator.clipboard.writeText(current.run)
    notice('Run ID copied')
  } catch {
    notice(current.run)
  }
}
for (const id of ['galaxy', 'worker']) {
  $(id).onclick = () => {
    coloring = id === 'worker'
    $('galaxy').setAttribute('aria-pressed', !coloring)
    $('worker').setAttribute('aria-pressed', coloring)
    distribution()
  }
}
document.addEventListener('keydown', (e) => {
  if (e.code === 'Space' && e.target === document.body && !$('guide').open) {
    e.preventDefault()
    $('toggle').click()
  }
})
discover()
poll()
