import { env } from 'cloudflare:workers'
import { Room } from '@telefunc/room'
import { Abort, getContext, shield } from 'telefunc'
import { Game, type GameRoom } from './server/game'
import { allowDrawing, allowPerSecond, LIMITS, takeSeat } from './server/limits'
import { Drawing, GameId, PenPosition, Request, VisitorKey } from './server/messages'

/** The game stays this long after everyone left, scores included. */
const KEEP_MS = 120_000

export const onJoinGame = shield(GameId, VisitorKey, async (gameId, visitorKey) => {
  const { address } = getContext()
  const { success: isInTime } = await env.JOINS.limit({ key: address })
  if (!isInTime) throw Abort('busy')
  const leaveSeat = takeSeat(address)
  if (!leaveSeat) throw Abort('busy')
  try {
    const { room, me, host } = await joinGame(gameId, await playerId(visitorKey))
    me.onLeave(leaveSeat)
    return { room, me, host }
  } catch (err) {
    leaveSeat()
    throw err
  }
})

async function joinGame(gameId: string, identity: string) {
  const { room, host } = await openGame(gameId)
  if (room.count >= LIMITS.players) throw Abort('full')

  const isArtist = (id: string | null) => host.meta.phase === 'drawing' && host.meta.artist === id
  const mayAdd = allowDrawing()
  const mayMove = allowPerSecond(LIMITS.penMovesPerSecond)
  const mayAsk = allowPerSecond(LIMITS.requestsPerSecond)
  Room.allow(room, {
    // Only the artist draws. Everything else goes to the host, which knows the rules.
    publish: ({ identity }, message) => {
      if (!isArtist(identity)) return false
      const { success, data } = Drawing.safeParse(message)
      return success && data.mark.turn === host.meta.turn && mayAdd(data.mark)
    },
    presence: ({ identity }, pen) => isArtist(identity) && PenPosition.safeParse(pen).success && mayMove(),
    send: (_from, to, request) => to.id === host.id && Request.safeParse(request).success && mayAsk(),
  })
  const me = await room.join({ identity, selfDelivery: false })
  return { room, me, host }
}

/** The room of the game and its host, which one server at a time runs. */
async function openGame(gameId: string) {
  const room: GameRoom = await Room.getOrCreate(gameId, { departureTimeout: KEEP_MS, tail: true })
  const host = await Room.host(room, Game.run)
  return { room, host }
}

/** The key stays between the page and the server, as whoever has it can play for this visitor. */
async function playerId(visitorKey: string): Promise<string> {
  const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(visitorKey))
  return new Uint8Array(hash).slice(0, 8).toHex()
}
