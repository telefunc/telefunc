import { env } from 'cloudflare:workers'
import { Room, RoomError } from '@telefunc/room'
import { Abort, getContext, shield } from 'telefunc'
import { Game, NEW_GAME, type GameRoom } from './server/game'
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
    const { room, me, hostId } = await joinGame(gameId, await playerId(visitorKey))
    me.onLeave(leaveSeat)
    return { room, me, hostId }
  } catch (err) {
    leaveSeat()
    throw err
  }
})

async function joinGame(gameId: string, identity: string) {
  const { room, hostId } = await openGame(gameId)
  if (room.count >= LIMITS.players) throw Abort('full')

  const isArtist = (id: string | null) => room.meta.phase === 'drawing' && room.meta.artist === id
  const mayAdd = allowDrawing()
  const mayMove = allowPerSecond(LIMITS.penMovesPerSecond)
  const mayAsk = allowPerSecond(LIMITS.requestsPerSecond)
  Room.allow(room, {
    // Only the artist draws. Everything else goes to the host, which knows the rules.
    publish: ({ identity }, message, { track }) => {
      if (track !== 'drawing' || !isArtist(identity)) return false
      const { success, data } = Drawing.safeParse(message)
      return success && data.mark.turn === room.meta.turn && mayAdd(data.mark)
    },
    presence: ({ identity }, pen) => isArtist(identity) && PenPosition.safeParse(pen).success && mayMove(),
    send: (_from, to, request) => to.id === hostId && Request.safeParse(request).success && mayAsk(),
  })
  const me = await room.join({ identity, selfDelivery: false })
  return { room, me, hostId }
}

/** The room of the game and the id of its host, which is started if there is none, or none that answers. */
async function openGame(gameId: string) {
  const room: GameRoom = await Room.getOrCreate(gameId, { meta: NEW_GAME, departureTimeout: KEEP_MS })
  const [host] = room.getParticipants({ hidden: true })
  if (host && (await isReachable(gameId, host.id))) return { room, hostId: host.id }

  if (!(await claimHosting(gameId, host?.id))) throw Abort('starting')
  if (host) await Room.removeParticipant(gameId, { id: host.id })
  return { room, hostId: await Game.host(await Room.get(gameId)) }
}

/** The host lives in the memory of one server, and is gone when that restarts. */
async function isReachable(gameId: string, id: string): Promise<boolean> {
  try {
    await Room.send(gameId, { id }, 'ping')
    return true
  } catch (err) {
    if (err instanceof RoomError) return false
    throw err
  }
}

/** True for one caller only, as `Room.create()` throws for everyone after the first. */
async function claimHosting(gameId: string, previousHost = 'none'): Promise<boolean> {
  try {
    await Room.create(`${gameId}:after:${previousHost}`, { emptyTimeout: 30_000 })
    return true
  } catch (err) {
    if (err instanceof RoomError && err.code === 'ROOM_EXISTS') return false
    throw err
  }
}

/** The key stays between the page and the server, as whoever has it can play for this visitor. */
async function playerId(visitorKey: string): Promise<string> {
  const hash = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(visitorKey))
  return new Uint8Array(hash).slice(0, 8).toHex()
}
