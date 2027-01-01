export { Chat }

import * as m from 'motion/react-m'
import { useEffect, useRef } from 'react'
import { COMPUTER, type GameState, type Line } from '../shared'
import { Face } from './RoomBar'
import type { View } from './GameClient'
import { SPRING } from './motion'

type Props = { view: View; state: GameState }

/** What was guessed in this turn, the newest at the bottom. */
function Chat({ view, state }: Props) {
  const lines = view.lines.filter(({ turn }) => turn === state.turn)
  const list = useRef<HTMLOListElement>(null)
  useEffect(() => {
    list.current?.scrollTo({ top: list.current.scrollHeight })
  }, [lines.length])

  return (
    <section className="flex min-h-0 flex-1 flex-col justify-end" aria-label="Guesses">
      {lines.length === 0 && state.players.length === 2 && state.artist === COMPUTER && (
        <p className="p-2 text-muted-foreground">You play with the computer until friends join.</p>
      )}
      <ol ref={list} className="flex flex-col gap-1.5 overflow-y-auto overscroll-contain" aria-live="polite">
        {lines.map((line, i) => (
          <ChatLine key={i} line={line} state={state} />
        ))}
      </ol>
    </section>
  )
}

function ChatLine({ line, state }: { line: Line; state: GameState }) {
  const player = state.players.find(({ id }) => id === line.playerId)
  return (
    <m.li
      layout="position"
      initial={{ opacity: 0, y: 12, scale: 0.95 }}
      animate={{ opacity: 1, y: 0, scale: 1 }}
      transition={SPRING}
      className="flex max-w-full items-center gap-2 self-start"
    >
      {player && <Face person={player} />}
      {line.type === 'solved' && (
        <span className="rounded-full bg-good px-3 py-1 font-semibold text-dark">{line.name} got it!</span>
      )}
      {line.type === 'guess' && (
        <span className="min-w-0 rounded-2xl bg-card px-3 md:bg-secondary py-1 wrap-anywhere">
          <span className="sr-only">{line.name}: </span>
          {line.text}
        </span>
      )}
    </m.li>
  )
}
