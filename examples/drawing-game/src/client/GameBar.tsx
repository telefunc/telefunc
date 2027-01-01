export { GameBar }

import { useState } from 'react'
import { COMPUTER, type GameState } from '../shared'
import type { GameClient, View } from './GameClient'
import { RoomBar, Connection } from './RoomBar'

type Props = { client: GameClient; view: View; state: GameState }

function GameBar({ client, view, state }: Props) {
  const [code, setCode] = useState('')
  const link = new URL(location.href)
  link.searchParams.delete('theme')

  async function share() {
    if (code) return
    const { renderSVG } = await import('uqr')
    setCode(`data:image/svg+xml,${encodeURIComponent(renderSVG(link.href))}`)
  }

  const rename = (name: string) => void client.ask({ type: 'rename', name })
  let connection = null
  if (view.status === 'reconnecting') connection = <Connection />
  if (view.status === 'lost') connection = <Connection message="Connection lost" retry={() => client.join()} />
  const people = state.players
    .filter(({ id }) => id !== COMPUTER)
    .map(({ id, name, color, score }) => {
      let detail = `${score} points`
      if (id === state.artist) detail = 'Drawing'
      if (id === view.playerId) return { id, name, color, rename }
      return { id, name, color, detail, away: view.away.has(id) }
    })
  return (
    <RoomBar
      title="Draw & guess"
      connection={connection}
      people={people}
      link={link.href}
      access="Anyone with the link can join this game."
      onShare={share}
    >
      <div className="qr">{code && <img src={code} alt="Scan to join the game" width="176" height="176" />}</div>
    </RoomBar>
  )
}
