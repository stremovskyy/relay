// Project the actual 3D checkpoints. Only the point sprites, soft dust and
// distant background are generated here. No simulation runs in the browser.
const canvas = document.querySelector('#space')
const ctx = canvas.getContext('2d', { alpha: false })
const bg = document.createElement('canvas')
const colors = ['#729cff', '#ff9d56']
export const palette = [
  '#a995ff',
  '#59d5ce',
  '#ffac74',
  '#79adff',
  '#f587c3',
  '#d6e67f',
  '#f37676',
  '#f7d574',
]
let w,
  h,
  scale,
  ratio,
  previous,
  current,
  started,
  interval,
  scheduled = false,
  workers = null
let yaw = 0,
  pitch = 0.22,
  zoom = 1

function random(seed) {
  return () => {
    seed = (Math.imul(1664525, seed) + 1013904223) >>> 0
    return seed / 4294967296
  }
}
const rng = random(529)
const stars = []
const star = () => ({
  light: Math.pow(rng(), 3),
  noise: rng(),
  dust: Array.from({ length: stars.length < 4096 ? 18 : 0 }, () => {
    const a = rng() * Math.PI * 2,
      r = (rng() + rng()) * 0.055
    return [r * Math.cos(a), r * Math.sin(a), rng() * 0.022 - 0.011, rng()]
  }),
})

// Bake a radial light falloff once per color, then composite additively.
const sprites = new Map()
function glow(color, x, y, r, alpha) {
  if (!sprites.has(color)) {
    const tile = document.createElement('canvas')
    tile.width = tile.height = 128
    const g = tile.getContext('2d'),
      grad = g.createRadialGradient(64, 64, 0, 64, 64, 64)
    for (const [p, a] of [
      [0, 'ff'],
      [0.08, 'dc'],
      [0.22, '88'],
      [0.44, '42'],
      [0.75, '0f'],
      [1, '00'],
    ])
      grad.addColorStop(p, color + a)
    g.fillStyle = grad
    g.fillRect(0, 0, 128, 128)
    sprites.set(color, tile)
  }
  ctx.globalAlpha = Math.min(1, alpha)
  ctx.drawImage(sprites.get(color), x - r, y - r, r * 2, r * 2)
}
function background() {
  const rand = random(9407)
  bg.width = canvas.width
  bg.height = canvas.height
  const b = bg.getContext('2d')
  b.scale(ratio, ratio)
  b.fillStyle = '#060712'
  b.fillRect(0, 0, w, h)
  for (let i = 0; i < 220; i++) {
    let x = rand() * w,
      y = h * (0.78 - (0.51 * x) / w + (rand() + rand() - 1) * 0.43)
    const g = b.createRadialGradient(x, y, 0, x, y, (0.04 + rand() * 0.25) * w)
    g.addColorStop(0, i % 2 ? '#51407810' : '#19396c13')
    g.addColorStop(1, '#090a1900')
    b.fillStyle = g
    b.fillRect(0, 0, w, h)
  }
  for (let i = 0; i < (w * h) / 215; i++) {
    const x = rand() * w,
      y = rand() * h,
      r = Math.pow(rand(), 9) * 0.96 + 0.22
    b.globalAlpha = rand() * 0.63 + 0.12
    b.fillStyle = i % 3 ? '#c6d7fe' : '#ffe4d4'
    b.beginPath()
    b.arc(x, y, r, 0, Math.PI * 2)
    b.fill()
    if (i % 57 === 0) {
      b.globalAlpha = 0.18
      b.fillRect(x - 3, y, 6, 0.6)
      b.fillRect(x, y - 3, 0.6, 6)
    }
  }
}

function resize() {
  w = canvas.clientWidth
  h = canvas.clientHeight
  ratio = Math.min(devicePixelRatio, 2)
  canvas.width = w * ratio
  canvas.height = h * ratio
  ctx.scale(ratio, ratio)
  background()
  invalidate()
}

function invalidate() {
  if (!scheduled) requestAnimationFrame(draw)
  scheduled = true
}
function draw(now) {
  scheduled = false
  ctx.globalAlpha = 1
  ctx.globalCompositeOperation = 'source-over'
  ctx.drawImage(bg, 0, 0, w, h)
  if (!current) return
  const t = Math.min(1, Math.max(0, (now - started) / interval))
  scale = Math.min(w / 4.85, h / 3.95) * zoom
  const sx = Math.sin(yaw),
    cx = Math.cos(yaw),
    sy = Math.sin(pitch),
    cy = Math.cos(pitch)
  const rot = 0.205,
    cr = Math.cos(rot),
    sr = Math.sin(rot)
  function project(x, y, z) {
    const u = x * cx + z * sx,
      k = z * cx - x * sx
    const v = y * cy - k * sy,
      depth = k * cy + y * sy
    const s = (scale * 8) / Math.max(2, 8 - depth)
    return [w * 0.5 + (u * cr - v * sr) * s, h * 0.48 - (u * sr + v * cr) * s, s]
  }
  const n = current.positions.length,
    density = Math.min(2, 1000 / n),
    dust = Math.min(18, Math.floor(24000 / n))
  ctx.globalCompositeOperation = 'lighter'
  for (let i = n - 1; i >= 0; i--) {
    const pos = current.positions[i],
      old = previous.positions[i]
    const x = old[0] * (1 - t) + pos[0] * t,
      y = old[1] * (1 - t) + pos[1] * t,
      z = old[2] * (1 - t) + pos[2] * t
    const [px, py, s] = project(x, y, z)
    if (px < -s || py < -s || px > w + s || py > h + s) continue
    // The server samples both galaxies together. Map the sample back
    // to the original block for worker colors.
    const index = 2 * Math.floor(Math.floor(i / 2) * current.count / n) + i % 2
    const color = workers?.get(current.workers?.[Math.floor(index / current.block)]) || colors[i % 2]
    if (i > 1 && n > 4096) {
      ctx.fillStyle = color
      ctx.globalAlpha = 0.32 + 0.56 * stars[i].light
      ctx.fillRect(px, py, 1.15, 1.15)
      continue
    }
    const style = stars[i],
      core = i < 2
    const light = style.light
    // Suppress bloom in the crowded inner disk so stars remain distinct.
    const center = current.positions[i % 2]
    const distance = Math.hypot(pos[0] - center[0], pos[1] - center[1], pos[2] - center[2])
    const power = Math.min(1, 0.065 + distance * 2.85) ** 1.6
    if (core) {
      glow(color, px, py, s * 1.38, 0.21)
      glow(color, px, py, s * 0.54, 0.56)
      glow(color, px, py, s * 0.19, 1)
      glow('#fff1d8', px, py, s * 0.086, 0.95)
    } else {
      glow(color, px, py, s * (0.068 + 0.19 * style.noise), 0.082 * density * power)
      ctx.fillStyle = color
      for (let j = 0; j < dust; j++) {
        const d = style.dust[j]
        const [ax, ay] = project(x + d[0], y + d[1], z + d[2])
        ctx.globalAlpha = (0.09 + d[3] * 0.42) * Math.min(1, density) * (0.3 + 0.7 * power)
        const size = Math.max(0.6, Math.min(1.75, s * 0.004)) * d[3] + 0.34
        ctx.fillRect(ax, ay, size, size)
      }
    }
    const r = core
      ? 4
      : (0.65 + light * 1.5) *
        Math.sqrt(s / 180) *
        Math.min(1.35, Math.sqrt(density)) *
        (0.38 + 0.62 * power)
    glow(color, px, py, r * 5, 0.38 + light * 0.46)
    glow(color, px, py, r * 2, 0.9)
    glow('#fff6ec', px, py, r * 1.08, 0.6 + light * 0.4)
    if (core || (light > 0.95 && power > 0.6)) {
      ctx.globalAlpha = core ? 0.68 : 0.46
      ctx.fillStyle = '#fff5ea'
      ctx.fillRect(px - 5 * r, py - 0.4, 10 * r, 0.8)
      ctx.fillRect(px - 0.4, py - 3 * r, 0.8, 6 * r)
    }
  }
  if (t < 1) invalidate()
}

export function display(frame) {
  while (stars.length < frame.positions.length) stars.push(star())
  previous = current?.session === frame.session ? current : frame
  current = frame
  started = performance.now()
  interval = Math.max(80, Math.min(500, frame.ms))
  invalidate()
}
export function tint(map) {
  workers = map
  invalidate()
}
export function magnify(factor) {
  zoom = Math.min(5, Math.max(0.3, zoom * factor))
  document.querySelector('#zoom').textContent = Math.round(zoom * 100) + '%'
  invalidate()
}
export function home() {
  yaw = 0
  pitch = 0.22
  zoom = 1
  magnify(1)
}
canvas.onpointerdown = (e) => canvas.setPointerCapture(e.pointerId)
canvas.onpointermove = (e) => {
  if (!canvas.hasPointerCapture(e.pointerId)) return
  yaw += e.movementX * 0.007
  pitch += e.movementY * 0.007
  invalidate()
}
canvas.onwheel = (e) => {
  e.preventDefault()
  magnify(Math.exp(-e.deltaY * 0.001))
}
canvas.ondblclick = home
new ResizeObserver(resize).observe(canvas)
