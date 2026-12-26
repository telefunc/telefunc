export { startField }

import { MAX_SIGNALS, fragmentShader, vertexShader } from './shader'
import { type Signal, subscribe } from './signal'

const MAX_PIXELS = 8_300_000
const CELL = 26
/** A signal that follows this soon after another on the same path joins it */
const REPEAT_TIME = 1100
const INTRO_TIME = 1500
const reducedMotion = '(prefers-reduced-motion: reduce)'

type Color = [red: number, green: number, blue: number, alpha: number]
type Colors = { ink: Color; light: Color }
const lightTheme: Colors = { ink: [0.09, 0.09, 0.07, 0.17], light: [0.9, 0.66, 0, 0.7] }
const darkTheme: Colors = { ink: [1, 1, 0.96, 0.15], light: [0.98, 0.88, 0.1, 0.45] }

/** Draws the field until the returned function is called */
function startField(canvas: HTMLCanvasElement) {
  const gl = canvas.getContext('webgl2', { alpha: true, premultipliedAlpha: true, antialias: false })
  if (!gl) return
  const program = createProgram(gl)
  if (!program) return
  const uniform = (name: string) => gl.getUniformLocation(program, name)
  const uniforms = {
    size: uniform('uSize'),
    intro: uniform('uIntro'),
    scroll: uniform('uScroll'),
    pointer: uniform('uPointer'),
    paths: uniform('uPaths'),
    progress: uniform('uProgress'),
    reach: uniform('uReach'),
    ink: uniform('uInk'),
    light: uniform('uLight'),
    origin: uniform('uOrigin'),
    cell: uniform('uCell'),
    columns: uniform('uColumns'),
    pixel: uniform('uPixel'),
  }

  const still = matchMedia(reducedMotion)
  const signals: (Signal & { start: number })[] = []
  const pointer = { x: 0, y: 0, strength: 0 }
  const target = { x: 0, y: 0, strength: 0 }
  const paths = new Float32Array(MAX_SIGNALS * 4)
  const progress = new Float32Array(MAX_SIGNALS)
  const reach = new Float32Array(MAX_SIGNALS)
  const opened = performance.now()
  let chevrons = 0
  let frame = 0

  const resize = () => {
    const { clientWidth, clientHeight } = canvas
    const scale = Math.min(devicePixelRatio, Math.sqrt(MAX_PIXELS / (clientWidth * clientHeight)))
    canvas.width = Math.round(clientWidth * scale)
    canvas.height = Math.round(clientHeight * scale)
    gl.viewport(0, 0, canvas.width, canvas.height)

    // Every chevron covers the same pixels of its cell, and one column is in the middle of the page
    const cell = Math.round(CELL * scale) / scale
    const middle = Math.round((clientWidth / 2) * scale) / scale
    const columnsBeside = Math.ceil(middle / cell)
    const columns = 2 * columnsBeside + 1
    chevrons = columns * Math.ceil(clientHeight / cell)
    gl.uniform2f(uniforms.size, clientWidth, clientHeight)
    gl.uniform2f(uniforms.origin, middle - columnsBeside * cell, cell / 2)
    gl.uniform1f(uniforms.cell, cell)
    gl.uniform1i(uniforms.columns, columns)
    gl.uniform1f(uniforms.pixel, 1 / scale)
    draw(performance.now())
  }

  const setSignals = (now: number) => {
    progress.fill(-1)
    signals.forEach((signal, i) => {
      const { fromX, fromY, toX, toY, start, duration } = signal
      paths.set([fromX - scrollX, fromY - scrollY, toX - scrollX, toY - scrollY], i * 4)
      progress[i] = (now - start) / duration
      reach[i] = signal.reach
    })
  }

  const draw = (now: number) => {
    let colors = lightTheme
    if (document.documentElement.classList.contains('dark')) colors = darkTheme
    let intro = Math.min(1, (now - opened) / INTRO_TIME)
    if (still.matches) intro = 1
    pointer.x += (target.x - pointer.x) * 0.12
    pointer.y += (target.y - pointer.y) * 0.12
    pointer.strength += (target.strength - pointer.strength) * 0.08
    setSignals(now)
    gl.uniform1f(uniforms.intro, Math.max(0, intro))
    gl.uniform1f(uniforms.scroll, scrollY)
    gl.uniform3f(uniforms.pointer, pointer.x, pointer.y, pointer.strength)
    gl.uniform4fv(uniforms.paths, paths)
    gl.uniform1fv(uniforms.progress, progress)
    gl.uniform1fv(uniforms.reach, reach)
    gl.uniform4fv(uniforms.ink, colors.ink)
    gl.uniform4fv(uniforms.light, colors.light)
    gl.clear(gl.COLOR_BUFFER_BIT)
    gl.drawArrays(gl.TRIANGLES, 0, 6 * chevrons)
  }

  /** Nothing moves by itself, so the field is drawn only while something changes */
  const isMoving = (now: number) => {
    const distance = Math.hypot(target.x - pointer.x, target.y - pointer.y)
    const isPointerMoving = distance > 0.5 || Math.abs(target.strength - pointer.strength) > 0.01
    return signals.length > 0 || isPointerMoving || now - opened < INTRO_TIME
  }
  const loop = (now: number) => {
    while (signals[0] && now - signals[0].start > signals[0].duration * 1.4) signals.shift()
    draw(now)
    frame = 0
    if (isMoving(now) && !still.matches) wake()
  }
  const wake = () => {
    frame ||= requestAnimationFrame(loop)
  }

  const send = (signal: Signal) => {
    if (still.matches || signals.length === MAX_SIGNALS) return
    const now = performance.now()
    if (signals.some((other) => now - other.start < REPEAT_TIME && isSamePath(signal, other))) return
    signals.push({ ...signal, start: now })
    wake()
  }

  const events = new AbortController()
  const options = { signal: events.signal, passive: true }
  const movePointer = (event: PointerEvent) => {
    if (event.pointerType !== 'mouse' || still.matches) return
    target.x = event.clientX
    target.y = event.clientY
    target.strength = 1
    wake()
  }
  const onPointerDown = (event: PointerEvent) => {
    movePointer(event)
    send({ fromX: event.pageX, fromY: event.pageY, toX: event.pageX, toY: event.pageY, reach: 0, duration: 800 })
  }
  const hidePointer = () => {
    target.strength = 0
    wake()
  }
  addEventListener('pointermove', movePointer, options)
  addEventListener('pointerdown', onPointerDown, options)
  document.documentElement.addEventListener('pointerleave', hidePointer, options)
  still.addEventListener('change', wake, options)
  addEventListener('scroll', wake, options)
  const themeObserver = new MutationObserver(wake)
  themeObserver.observe(document.documentElement, { attributeFilter: ['class'] })
  const sizeObserver = new ResizeObserver(resize)
  sizeObserver.observe(canvas)
  const unsubscribe = subscribe(send)
  wake()
  canvas.dataset.started = 'true'

  return () => {
    cancelAnimationFrame(frame)
    events.abort()
    themeObserver.disconnect()
    sizeObserver.disconnect()
    unsubscribe()
  }
}

function isSamePath(a: Signal, b: Signal) {
  const start = Math.hypot(a.fromX - b.fromX, a.fromY - b.fromY)
  const end = Math.hypot(a.toX - b.toX, a.toY - b.toY)
  return start + end < 4
}

function createProgram(gl: WebGL2RenderingContext) {
  const program = gl.createProgram()
  const sources = [
    [gl.VERTEX_SHADER, vertexShader],
    [gl.FRAGMENT_SHADER, fragmentShader],
  ] as const
  for (const [type, source] of sources) {
    const shader = gl.createShader(type)
    if (!shader) return null
    gl.shaderSource(shader, source)
    gl.compileShader(shader)
    gl.attachShader(program, shader)
  }
  gl.linkProgram(program)
  if (!gl.getProgramParameter(program, gl.LINK_STATUS)) return null
  gl.useProgram(program)
  gl.enable(gl.BLEND)
  gl.blendFunc(gl.ONE, gl.ONE_MINUS_SRC_ALPHA)
  return program
}
