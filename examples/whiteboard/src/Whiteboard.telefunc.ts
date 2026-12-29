export { onOpenBoard }

import { env } from 'cloudflare:workers'
import { Room } from '@telefunc/room'
import { Abort, getContext, shield } from 'telefunc'
import { z } from 'zod'
import { LIMITS, NAME_PATTERN } from './limits'
import { GUEST_NAMES, type Person } from './people'
import { Board, type BoardRoom } from './server/Board'

const Name = z
  .string()
  .trim()
  .max(LIMITS.name)
  .regex(new RegExp(`^${NAME_PATTERN}$`, 'u'))
const TOO_MANY_PEOPLE = 'This board is full of people. Try again when someone leaves.'
const PersonSchema = z.strictObject({ name: Name })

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
    meta: (_from, person) => PersonSchema.safeParse(person).success,
  })

  const me = await room.join({ meta: { name: input.name ?? unusedName(room) } })
  // People who come at the same moment all pass the check above
  const position = room.getParticipants().findIndex((person) => person.id === me.id)
  if (position >= LIMITS.people) {
    await me.leave()
    throw Abort(TOO_MANY_PEOPLE)
  }

  // The page can only read `doc`. It draws with `draw()`, which checks what it's sent.
  return { boardId, room, me, doc: board.doc, draw: (elements: unknown[]) => board.draw(elements) }
})

function unusedName(room: BoardRoom): string {
  const used = room.getParticipants().map((person) => person.meta.name)
  return GUEST_NAMES.find((name) => !used.includes(name)) ?? 'Guest'
}
