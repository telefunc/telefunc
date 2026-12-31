export { onOpenBoard }

import { env } from 'cloudflare:workers'
import { Room } from '@telefunc/room'
import { Abort, getContext, shield } from 'telefunc'
import { z } from 'zod'
import { LIMITS, NAME_PATTERN } from './limits'
import { guests, colors } from './guests'
import { Board, type BoardRoom } from './server/Board'

const Name = z
  .string()
  .trim()
  .max(LIMITS.name)
  .regex(new RegExp(`^${NAME_PATTERN}$`, 'u'))
const TOO_MANY_PEOPLE = 'This board is full of people. Try again when someone leaves.'
const PersonSchema = z.strictObject({ name: Name, color: z.string() })

/** Opens a board, or a new one without a `boardId`. Whoever has the link may draw on it. */
const onOpenBoard = shield({ boardId: z.uuid().optional(), name: Name.optional() }, async (input) => {
  const { ip } = getContext<{ ip: string }>()
  const { success } = await env.OpenLimit.limit({ key: ip })
  if (!success) throw Abort('You opened many boards in a short time. Try again in a moment.')

  const boardId = input.boardId ?? crypto.randomUUID()
  const room: BoardRoom = await Room.getOrCreate(boardId)
  if (room.count >= LIMITS.people) throw Abort(TOO_MANY_PEOPLE)
  const board = await Board.open(room)
  Room.allow(room, {
    presence: true,
    meta: (from, person) => PersonSchema.safeParse(person).success && from.meta?.color === person.color,
  })

  const me = await joinAsGuest(room, input.name)
  // People who come at the same moment all pass the check above
  const position = room.getParticipants().findIndex((person) => person.id === me.id)
  if (position >= LIMITS.people) {
    await me.leave()
    throw Abort(TOO_MANY_PEOPLE)
  }

  // The page can only read `doc`. It draws with `draw()`, which checks what it's sent.
  return { boardId, room, me, doc: board.doc, draw: (elements: unknown[]) => board.draw(elements) }
})

/** Each guest is one person, also when two people come at the same moment. */
async function joinAsGuest(room: BoardRoom, preferred?: string) {
  const people = room.getParticipants()
  const names = new Set(people.map((person) => person.meta.name))
  for (const [i, guest] of guests.entries()) {
    if (names.has(guest) || people.some((person) => person.identity === guest)) continue
    let name = guest
    if (preferred && !names.has(preferred)) name = preferred
    const meta = { name, color: colors[i % colors.length] }
    const me = await room.join({ identity: guest, unique: 'reject', meta })
    if (me) return me
  }
  throw Abort(TOO_MANY_PEOPLE)
}
