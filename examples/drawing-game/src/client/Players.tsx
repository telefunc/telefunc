export { Players }

import { cn } from 'cn'
import { Pencil } from 'lucide-react'
import { AnimatePresence } from 'motion/react'
import * as m from 'motion/react-m'
import { type GameState, type Player } from '../shared'
import { Avatar } from './Avatar'
import type { View } from './GameClient'
import { SPRING } from './motion'

type Props = { view: View; state: GameState }

/** Everyone by score. A row moves when its rank changes. */
function Players({ view, state }: Props) {
  const ranking = [...state.players].sort((a, b) => b.score - a.score)
  return (
    <ul className="players" aria-label="Players">
      <AnimatePresence initial={false}>
        {ranking.map((player) => (
          <m.li
            key={player.id}
            layout
            initial={{ opacity: 0, scale: 0.8 }}
            animate={{ opacity: 1, scale: 1 }}
            exit={{ opacity: 0, scale: 0.8 }}
            transition={SPRING}
            className={cn(
              'flex shrink-0 items-center gap-2 rounded-full py-1 pr-3 pl-1 md:gap-3',
              player.gain > 0 && 'bg-good text-dark',
              view.away.has(player.id) && 'opacity-45',
            )}
          >
            <Avatar player={player} className="size-7" />
            <span className="truncate font-semibold">{player.name}</span>
            {player.id === view.playerId && <small className="opacity-65">you</small>}
            {player.id === state.artist && <Pencil className="size-4 shrink-0" aria-label="is drawing" />}
            {hasGuessed(player, state) && <span className="sr-only">got it</span>}
            <m.b
              key={player.score}
              className="ml-auto tabular-nums"
              initial={{ scale: 1.5 }}
              animate={{ scale: 1 }}
              transition={SPRING}
            >
              {player.score}
            </m.b>
          </m.li>
        ))}
      </AnimatePresence>
    </ul>
  )
}

function hasGuessed({ id, gain }: Player, { artist }: GameState): boolean {
  return gain > 0 && id !== artist
}
