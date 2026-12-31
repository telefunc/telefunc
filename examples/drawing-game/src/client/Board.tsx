export { Board }

import { Pencil } from 'lucide-react'
import { AnimatePresence } from 'motion/react'
import * as m from 'motion/react-m'
import { type ComponentProps, type ReactNode, type RefObject, useEffect, useRef, useState } from 'react'
import { CANVAS, COMPUTER, type GameState, type Player } from '../shared'
import { Avatar } from './Avatar'
import type { GameClient, View } from './GameClient'
import { Ink } from './ink'
import { SPRING } from './motion'
import type { Tool } from './tool'
import { Button } from './ui/button'
import { usePen } from './usePen'
import { artistOf, nameOf } from './wording'

type Props = { client: GameClient; view: View; state: GameState; tool: Tool }

/** Someone else's line is drawn this far behind, which hides that it arrives in batches. */
const DELAY_MS = 180
const SLOWEST = 0.08 // Units per millisecond
const PEN_SMOOTHING_MS = 60
/** While the pen is up it can travel the width of the paper in a quarter of a second. */
const PEN_SPEED = CANVAS.width / 250

function Board({ client, view, state, tool }: Props) {
  const canvas = useRef<HTMLCanvasElement>(null)
  const pen = useRef<HTMLDivElement>(null)
  const isMine = state.artist === view.playerId
  const isDrawing = isMine && state.phase === 'drawing'
  useInk({ client, canvas, pen, isMine })
  const penHandlers = usePen(client, tool)
  const label = `The drawing of ${nameOf(artistOf(state))}`
  let access: ComponentProps<'canvas'> = { role: 'img', 'aria-label': label }
  if (isDrawing) {
    const help = 'Your drawing. The arrow keys move the pen, and Space puts it down and lifts it.'
    access = { className: 'mine', tabIndex: 0, 'aria-label': help, ...penHandlers }
  }

  const isTimed = state.phase !== 'paused'
  return (
    <div className="stage">
      <div className="paper">
        {isTimed && <TimeLeft key={state.phase + state.turn} client={client} state={state} />}
        <canvas ref={canvas} {...access} />
        <div ref={pen} className="pencil" aria-hidden hidden>
          <Pencil />
        </div>
        {state.artist === COMPUTER && isTimed && (
          <a className="credit" href="https://quickdraw.withgoogle.com/data" target="_blank">
            Doodle: Google’s Quick, Draw!
          </a>
        )}
        <AnimatePresence>
          <Notice key={state.phase} client={client} view={view} state={state} />
        </AnimatePresence>
      </div>
    </div>
  )
}

/** The edge of the paper, which shortens as the time runs out. */
function TimeLeft({ client, state }: { client: GameClient; state: GameState }) {
  const [elapsed] = useState(() => state.lasts - client.timeLeft(state))
  const timing = { animationDuration: `${state.lasts}ms`, animationDelay: `${-elapsed}ms` }
  return (
    <svg className="time-left" aria-hidden>
      <rect pathLength="1" style={timing} />
    </svg>
  )
}

/** Keeps the canvas up to date at display rate. */
function useInk({ client, canvas, pen, isMine }: InkOptions) {
  const isOwn = useRef(isMine)
  isOwn.current = isMine
  useEffect(() => {
    if (!canvas.current || !pen.current) return
    const { sketch } = client
    const board = canvas.current
    const pencil = pen.current
    const ink = new Ink(board)
    ink.draw(sketch.shapes)
    const reduced = matchMedia('(prefers-reduced-motion: reduce)')
    let frame: number | undefined
    let pending = false
    let before = 0
    let scale = 1
    let shown: { x: number; y: number } | null = null

    function schedule() {
      frame ??= requestAnimationFrame(follow)
    }

    // Several pen samples can arrive in one frame. Draw the line just once.
    sketch.onChange = (change) => {
      pending = change === 'added'
      if (change === 'replaced') {
        ink.wipe()
        ink.draw(sketch.shapes)
      }
      schedule()
    }
    function follow(now: number) {
      frame = undefined
      const elapsed = Math.min(32, now - before)
      before = now
      let remaining = 0
      if (pending) {
        let step = Infinity
        if (isOwn.current === false && reduced.matches === false) {
          remaining = ink.remaining(sketch.shapes)
          step = elapsed * Math.max(SLOWEST, remaining / DELAY_MS)
        }
        ink.draw(sketch.shapes, step)
        pending = remaining > step
        if (pending) schedule()
      }
      let target = ink.tip
      if (isOwn.current) target = client.keyPen
      else if (remaining <= 0 && client.pen) target = client.pen
      if (target === null || client.getView().state?.phase !== 'drawing') {
        pencil.hidden = true
        shown = null
        return
      }
      pencil.hidden = false
      shown ??= target
      const dx = target.x - shown.x
      const dy = target.y - shown.y
      const distance = Math.hypot(dx, dy)
      // Stay on the wet ink, but travel to the next stroke without drawing a line between them.
      if (reduced.matches || distance < 0.25 || (remaining > 0 && distance < 24)) {
        shown = target
      } else {
        const share = Math.min(1 - Math.exp(-elapsed / PEN_SMOOTHING_MS), (PEN_SPEED * elapsed) / distance)
        shown = { x: shown.x + dx * share, y: shown.y + dy * share }
        schedule()
      }
      pencil.style.transform = `translate(${shown.x * scale}px, ${shown.y * scale}px)`
    }

    const observer = new ResizeObserver(([entry]) => {
      scale = entry.contentRect.width / CANVAS.width
      schedule()
    })
    observer.observe(board)
    client.onPenChange = schedule
    const unsubscribe = client.subscribe(schedule)
    return () => {
      observer.disconnect()
      unsubscribe()
      client.onPenChange = () => {}
      sketch.onChange = () => {}
      if (frame !== undefined) cancelAnimationFrame(frame)
    }
  }, [client, canvas, pen])
}

type InkOptions = {
  client: GameClient
  canvas: RefObject<HTMLCanvasElement | null>
  pen: RefObject<HTMLDivElement | null>
  isMine: boolean
}

/** What lies on the paper between two drawings. */
function Notice({ client, view, state }: Omit<Props, 'tool'>) {
  const isMine = state.artist === view.playerId
  if (state.phase === 'paused') {
    return (
      <Sheet>
        <h2 className="text-4xl font-extrabold">Still there?</h2>
        <Button size="lg" onClick={() => client.ask({ type: 'ready' })}>
          Go on
        </Button>
      </Sheet>
    )
  }
  if (state.phase === 'choosing' && isMine) return <Choices client={client} view={view} state={state} />
  if (state.phase === 'choosing') return <Waiting artist={artistOf(state)} />
  if (state.phase === 'reveal') return <Reveal state={state} />
  return null
}

function Sheet({ children }: { children: ReactNode }) {
  return (
    <m.div
      className="sheet"
      initial={{ opacity: 0, scale: 0.94 }}
      animate={{ opacity: 1, scale: 1 }}
      exit={{ opacity: 0, transition: { duration: 0.12 } }}
      transition={SPRING}
    >
      {children}
    </m.div>
  )
}

function Waiting({ artist }: { artist: Player | undefined }) {
  if (!artist) return null
  return (
    <Sheet>
      <Avatar player={artist} className="size-24 md:size-36" />
    </Sheet>
  )
}

function Choices({ client, view, state }: Omit<Props, 'tool'>) {
  const isAlone = state.players.some(({ id }) => id === COMPUTER)
  return (
    <Sheet>
      <h2 className="text-2xl font-bold max-md:sr-only">Pick a word</h2>
      <div className="grid w-full gap-2 md:grid-cols-3 md:gap-3">
        {view.choices.map((word) => (
          <button key={word} className="choice" onClick={() => client.ask({ type: 'choose', word })}>
            {word}
          </button>
        ))}
      </div>
      {isAlone && <p>The computer doesn’t know the word. It guesses by your lines.</p>}
    </Sheet>
  )
}

function Reveal({ state }: { state: GameState }) {
  const gained = state.players.filter(({ gain }) => gain > 0).sort((a, b) => b.gain - a.gain)
  return (
    <div className="gains" role="status">
      {gained.length === 0 && <p className="gain">Nobody got it this time</p>}
      {gained.map((player, i) => (
        <m.p
          key={player.id}
          className="gain"
          initial={{ y: 40, scale: 0.6, opacity: 0 }}
          animate={{ y: 0, scale: 1, opacity: 1 }}
          transition={{ ...SPRING, delay: i * 0.07 }}
        >
          <Avatar player={player} className="size-9" />
          <span className="sr-only">{player.name}</span>+{player.gain}
        </m.p>
      ))}
    </div>
  )
}
