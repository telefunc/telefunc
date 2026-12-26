export { onOpenBoard }

import { env } from 'cloudflare:workers'
import { Room } from '@telefunc/room'
import { readOnly } from '@telefunc/yjs'
import { Abort, getContext, shield } from 'telefunc'
import { z } from 'zod'
import { LIMITS, NAME_PATTERN } from './limits'
import { GUEST_NAMES, type Person, type Presence } from './people'
import { Board } from './server/Board'

const Name = z
  .string()
  .trim()
  .max(LIMITS.name)
  .regex(new RegExp(`^${NAME_PATTERN}$`, 'u'))
const TOO_MANY_PEOPLE = 'This board is full of people. It opens when someone leaves.'
const PersonSchema = z.strictObject({ name: Name })

/** Opens a board, or a new one without a `boardId`. Whoever has the link may draw on it. */
const onOpenBoard = shield({ boardId: z.uuid().optional(), name: Name.optional() }, async (input) => {
  const { ip } = getContext<{ ip: string }>()
  const { success } = await env.OpenLimit.limit({ key: ip })
  if (!success) throw Abort('You opened many boards in a short time. This one opens by itself in a moment.')

  const boardId = input.boardId ?? crypto.randomUUID()
  const room = await Room.getOrCreate<{}, Person, never, Presence>(boardId)
  if (room.count >= LIMITS.people) throw Abort(TOO_MANY_PEOPLE)
  Room.allow(room, {
    presence: true,
    meta: (_from, person) => PersonSchema.safeParse(person).success,
  })

  const [me, board] = await Promise.all([
    room.join({ meta: { name: input.name ?? unusedName(room) } }),
    Board.open(boardId),
  ])
  // People who come at the same moment all pass the check above
  const position = room.getParticipants().findIndex((person) => person.id === me.id)
  if (position >= LIMITS.people) {
    await me.leave()
    throw Abort(TOO_MANY_PEOPLE)
  }

  // The page sees every change in `doc`, and draws with `draw()`, which checks what it's sent
  return { boardId, room, me, doc: readOnly(board.doc), draw: (elements: unknown[]) => board.draw(elements) }
})

function unusedName(room: Room<{}, Person, never, Presence>): string {
  const used = room.getParticipants().map((person) => person.meta.name)
  return GUEST_NAMES.find((name) => !used.includes(name)) ?? 'Guest'
}
