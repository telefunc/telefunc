export { startField }

import { MAX_SIGNALS, fragmentShader, vertexShader } from './shader'
import { type Signal, subscribe } from './signal'

const MAX_PIXELS = 2_400_000
const reducedMotion = '(prefers-reduced-motion: reduce)'

type Colors = { ink: number[]; light: number[]; inkAlpha: number }
const lightTheme: Colors = { ink: [0.09, 0.09, 0.07], light: [0.93, 0.7, 0], inkAlpha: 0.17 }
const darkTheme: Colors = { ink: [1, 1, 0.96], light: [0.98, 0.88, 0.1], inkAlpha: 0.15 }

/** From the back to the front */
const layers = [
  { cell: 13, parallax: 0.25, strength: 0.4 },
  { cell: 26, parallax: 0.7, strength: 1 },
]

/** Draws the field until the returned function is called */
function startField(canvas: HTMLCanvasElement) {
  const gl = canvas.getContext('webgl2', { alpha: true, premultipliedAlpha: true, antialias: false })
  if (!gl) return
  const program = createProgram(gl)
  if (!program) return
  const uniform = (name: string) => gl.getUniformLocation(program, name)
  const uniforms = {
    size: uniform('uSize'),
    time: uniform('uTime'),
    scroll: uniform('uScroll'),
    pointer: uniform('uPointer'),
    paths: uniform('uPaths'),
    progress: uniform('uProgress'),
    ink: uniform('uInk'),
    light: uniform('uLight'),
    inkAlpha: uniform('uInkAlpha'),
    cell: uniform('uCell'),
    parallax: uniform('uParallax'),
    strength: uniform('uStrength'),
    columns: uniform('uColumns'),
  }

  const still = matchMedia(reducedMotion)
  const signals: (Signal & { start: number })[] = []
  const pointer = { x: 0, y: 0, strength: 0, target: 0 }
  const paths = new Float32Array(MAX_SIGNALS * 4)
  const progress = new Float32Array(MAX_SIGNALS)
  let frame = 0

  const resize = () => {
    const { clientWidth, clientHeight } = canvas
    const scale = Math.min(devicePixelRatio, 2, Math.sqrt(MAX_PIXELS / (clientWidth * clientHeight)))
    canvas.width = Math.round(clientWidth * scale)
    canvas.height = Math.round(clientHeight * scale)
    gl.viewport(0, 0, canvas.width, canvas.height)
    draw(performance.now())
  }

  const setSignals = (now: number) => {
    progress.fill(-1)
    signals.slice(-MAX_SIGNALS).forEach((signal, i) => {
      const { fromX, fromY, toX, toY, start, duration } = signal
      paths.set([fromX - scrollX, fromY - scrollY, toX - scrollX, toY - scrollY], i * 4)
      progress[i] = (now - start) / duration
    })
  }

  const draw = (now: number) => {
    let colors = lightTheme
    if (document.documentElement.classList.contains('dark')) colors = darkTheme
    let time = now / 1000
    if (still.matches) time = 0
    pointer.strength += (pointer.target - pointer.strength) * 0.08
    setSignals(now)
    const { clientWidth, clientHeight } = canvas
    gl.uniform2f(uniforms.size, clientWidth, clientHeight)
    gl.uniform1f(uniforms.time, time)
    gl.uniform1f(uniforms.scroll, scrollY)
    gl.uniform3f(uniforms.pointer, pointer.x, pointer.y, pointer.strength)
    gl.uniform4fv(uniforms.paths, paths)
    gl.uniform1fv(uniforms.progress, progress)
    gl.uniform3fv(uniforms.ink, colors.ink)
    gl.uniform3fv(uniforms.light, colors.light)
    gl.uniform1f(uniforms.inkAlpha, colors.inkAlpha)
    gl.clear(gl.COLOR_BUFFER_BIT)
    for (const { cell, parallax, strength } of layers) {
      const columns = Math.ceil(clientWidth / cell)
      const rows = Math.ceil(clientHeight / cell) + 1
      gl.uniform1f(uniforms.cell, cell)
      gl.uniform1f(uniforms.parallax, parallax)
      gl.uniform1f(uniforms.strength, strength)
      gl.uniform1i(uniforms.columns, columns)
      gl.drawArrays(gl.TRIANGLES, 0, 6 * columns * rows)
    }
  }

  const loop = (now: number) => {
    while (signals[0] && now - signals[0].start > signals[0].duration * 1.4) signals.shift()
    draw(now)
    frame = requestAnimationFrame(loop)
  }
  const restart = () => {
    cancelAnimationFrame(frame)
    if (still.matches) return draw(0)
    frame = requestAnimationFrame(loop)
  }

  const send = (signal: Signal) => {
    if (still.matches) return
    signals.push({ ...signal, start: performance.now() })
  }

  const events = new AbortController()
  const options = { signal: events.signal, passive: true }
  const movePointer = (event: PointerEvent) => {
    if (event.pointerType !== 'mouse') return
    pointer.x = event.clientX
    pointer.y = event.clientY
    pointer.target = 1
  }
  const onPointerDown = (event: PointerEvent) => {
    movePointer(event)
    send({ fromX: event.pageX, fromY: event.pageY, toX: event.pageX, toY: event.pageY, duration: 800 })
  }
  const hidePointer = () => {
    pointer.target = 0
  }
  addEventListener('pointermove', movePointer, options)
  addEventListener('pointerdown', onPointerDown, options)
  document.documentElement.addEventListener('pointerleave', hidePointer, options)
  still.addEventListener('change', restart, options)
  const drawStill = () => {
    if (still.matches) draw(0)
  }
  addEventListener('scroll', drawStill, options)
  const themeObserver = new MutationObserver(drawStill)
  themeObserver.observe(document.documentElement, { attributeFilter: ['class'] })
  const sizeObserver = new ResizeObserver(resize)
  sizeObserver.observe(canvas)
  const unsubscribe = subscribe(send)
  restart()
  canvas.dataset.started = 'true'

  return () => {
    cancelAnimationFrame(frame)
    events.abort()
    themeObserver.disconnect()
    sizeObserver.disconnect()
    unsubscribe()
  }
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
