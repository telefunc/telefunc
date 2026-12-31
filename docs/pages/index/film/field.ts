export { createField }
export type { Field, Signal }

import type { Point } from './places'
import { MAX_SIGNALS, fragmentShader, vertexShader } from './shader'
import { lerp } from './time'

const MAX_PIXELS = 8_300_000
const CELL = 26
/** The name above a screen */
const BAR = 40
/** How long the light of a signal is seen, in seconds */
const DURATION = 0.75
const FADE = 1.4
const INTRO = 1500
const ink = [1, 1, 0.96, 0.2]
const light = [1, 0.89, 0.09, 0.95]

type Field = { draw(): void; stop(): void }
/** Light that runs through the arrows at a time in seconds: from one screen to the other, or from between them to both */
type Signal = { at: number; from: 0 | 1 | 'middle'; place: Point; reach: number }
type Box = { left: number; top: number; right: number; bottom: number; scale: number }

/** Draws the arrows as they are at the film's time */
function createField(
  canvas: HTMLCanvasElement,
  getMoment: () => { time: number; signals: Signal[] },
): Field | undefined {
  const gl = canvas.getContext('webgl2', { alpha: true, premultipliedAlpha: true, antialias: false })
  if (!gl) return
  const program = createProgram(gl)
  if (!program) return
  const uniform = (name: string) => gl.getUniformLocation(program, name)
  const uniforms = {
    size: uniform('uSize'),
    intro: uniform('uIntro'),
    pointer: uniform('uPointer'),
    paths: uniform('uPaths'),
    progress: uniform('uProgress'),
    reach: uniform('uReach'),
    origin: uniform('uOrigin'),
    cell: uniform('uCell'),
    columns: uniform('uColumns'),
    pixel: uniform('uPixel'),
  }
  gl.uniform4fv(uniform('uInk'), ink)
  gl.uniform4fv(uniform('uLight'), light)

  const still = matchMedia('(prefers-reduced-motion: reduce)')
  const paths = new Float32Array(MAX_SIGNALS * 4)
  const progress = new Float32Array(MAX_SIGNALS)
  const reach = new Float32Array(MAX_SIGNALS)
  const pointer = { x: 0, y: 0, strength: 0 }
  const opened = performance.now()
  let screens: Box[] = []
  let chevrons = 0
  let isResting = false

  const resize = () => {
    const { clientWidth, clientHeight } = canvas
    const scale = Math.min(devicePixelRatio, Math.sqrt(MAX_PIXELS / (clientWidth * clientHeight)))
    canvas.width = Math.round(clientWidth * scale)
    canvas.height = Math.round(clientHeight * scale)
    gl.viewport(0, 0, canvas.width, canvas.height)
    screens = getScreens(canvas)
    isResting = false

    // Every chevron covers the same pixels of its cell, and one column is in the middle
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
    draw()
  }

  const draw = () => {
    if (screens.length < 2) return
    const { time, signals } = getMoment()
    progress.fill(-1)
    const lit = signals.filter(({ at }) => time >= at && time < at + DURATION * FADE)
    // Nothing moves until the next signal
    if (isResting && lit.length === 0) return
    isResting = lit.length === 0 && performance.now() - opened > INTRO
    const running = lit.flatMap((signal) => getPaths(signal, screens))
    // The newest ones, when there are too many
    for (const [i, { path, signal }] of running.slice(-MAX_SIGNALS).entries()) {
      paths.set(path, i * 4)
      progress[i] = (time - signal.at) / DURATION
      reach[i] = signal.reach
    }
    let intro = Math.min(1, (performance.now() - opened) / INTRO)
    if (still.matches) intro = 1
    gl.uniform1f(uniforms.intro, intro)
    gl.uniform3f(uniforms.pointer, pointer.x, pointer.y, pointer.strength)
    gl.uniform4fv(uniforms.paths, paths)
    gl.uniform1fv(uniforms.progress, progress)
    gl.uniform1fv(uniforms.reach, reach)
    gl.clear(gl.COLOR_BUFFER_BIT)
    gl.drawArrays(gl.TRIANGLES, 0, 6 * chevrons)
  }

  const observer = new ResizeObserver(resize)
  observer.observe(canvas)
  return { draw, stop: () => observer.disconnect() }
}

function getScreens(canvas: HTMLCanvasElement): Box[] {
  const origin = canvas.getBoundingClientRect()
  const screens = canvas.parentElement?.querySelectorAll('.screen') ?? []
  return [...screens].map((screen) => {
    const { left, top, right, bottom } = screen.getBoundingClientRect()
    return {
      left: left - origin.left,
      top: top - origin.top,
      right: right - origin.left,
      bottom: bottom - origin.top,
      scale: (right - left) / screen.clientWidth,
    }
  })
}

/** The ways of a signal between the screens, which are beside or above each other */
function getPaths(signal: Signal, [first, second]: Box[]) {
  const isBeside = second.left > first.right
  const { place } = signal
  const x = lerp(first.left, first.right, place.w) + place.x * first.scale
  const y = first.top + (BAR + place.y) * first.scale
  let ends = [first.right, y, second.left, y]
  if (isBeside === false) ends = [x, first.bottom, x, second.top]
  const [x0, y0, x1, y1] = ends
  const middle = [(x0 + x1) / 2, (y0 + y1) / 2]
  if (signal.from === 'middle') {
    return [
      { signal, path: [...middle, x0, y0] },
      { signal, path: [...middle, x1, y1] },
    ]
  }
  if (signal.from === 1) return [{ signal, path: [x1, y1, x0, y0] }]
  return [{ signal, path: ends }]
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
