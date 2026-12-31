export { Players }

import { cn } from 'cn'
import { Pencil } from 'lucide-react'
import { AnimatePresence } from 'motion/react'
import * as m from 'motion/react-m'
import { useState } from 'react'
import { LIMITS } from '../limits'
import { COMPUTER, type GameState, type Player } from '../shared'
import { Face } from './RoomBar'
import { Avatar } from './Avatar'
import type { GameClient, View } from './GameClient'
import { SPRING } from './motion'

type Props = { client: GameClient; view: View; state: GameState }

/** Everyone by score. A row moves when its rank changes. */
function Players({ client, view, state }: Props) {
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
            {player.id === COMPUTER && <Avatar player={player} className="size-7" />}
            {player.id !== COMPUTER && <Face person={player} />}
            {player.id === view.playerId && <OwnName client={client} player={player} />}
            {player.id !== view.playerId && <span className="truncate font-semibold">{player.name}</span>}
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

function OwnName({ client, player }: { client: GameClient; player: Player }) {
  const [isEditing, setIsEditing] = useState(false)
  if (!isEditing) {
    return (
      <button className="own-name" onClick={() => setIsEditing(true)} title="Change your name">
        <span>{player.name}</span> <small>you</small>
      </button>
    )
  }
  const save = (name: string) => {
    setIsEditing(false)
    if (name.trim() && name.trim() !== player.name) void client.ask({ type: 'rename', name: name.trim() })
  }
  return (
    <input
      className="w-28 text-base min-w-0 rounded-md bg-card px-1.5 font-semibold text-foreground outline-2 outline-ring"
      aria-label="Your name"
      defaultValue={player.name}
      maxLength={LIMITS.name}
      ref={(input) => input?.select()}
      onBlur={(event) => save(event.target.value)}
      onKeyDown={(event) => {
        if (event.key === 'Enter') event.currentTarget.blur()
        if (event.key === 'Escape') setIsEditing(false)
      }}
    />
  )
}
