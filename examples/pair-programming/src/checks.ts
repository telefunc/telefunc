// What the server accepts from a page. The page itself imports only the types.
export { RoomToOpen, ProblemId, Code, Report, isOwnCaret, mayBecome, keepUsable }

import type { AwarenessPresence } from '@telefunc/yjs/awareness'
import type * as Y from 'yjs'
import { z } from 'zod'
import { LIMITS } from './limits'
import { isFree, type Member } from './member'
import { PROBLEMS } from './problems'
import { codeOf } from './shared'

// Without control characters, or those that turn the direction of the text around
const PRINTED = /^[\p{L}\p{M}\p{N}\p{P}\p{S} ]+$/u
const Name = z
  .string()
  .max(LIMITS.nameLength)
  .regex(PRINTED)
  .refine((name) => name === name.trim())

const RoomToOpen = z.strictObject({
  /** A new room without it. */
  roomId: z.nanoid().optional(),
  /** Chosen by the page, and the same when it comes back after a lost connection. */
  authorKey: z.nanoid(),
  name: Name.optional().catch(undefined),
})

const ProblemId = z.enum(PROBLEMS.map(({ id }) => id))

/** Two people who write at the same time can pass the editor's limit together. */
const CODE_MAX = 2 * LIMITS.codeLength
const Code = z.string().max(CODE_MAX)

const Line = z.string().max(LIMITS.lineLength)

/** What the page that runs the code tells everyone about it. */
type Report = z.infer<typeof Report>
const Report = z.strictObject({
  status: z.enum(['running', 'finished', 'stopped', 'failed']),
  note: Line,
  /** `text`: what the test's call returned, or the error it threw. */
  results: z.array(z.strictObject({ passed: z.boolean(), text: Line })).max(20),
  /** `test`: how many tests had finished when the line was printed. */
  logs: z.array(z.strictObject({ test: z.int().min(0), text: Line })).max(LIMITS.outputLines),
})

const Id = z.strictObject({ client: z.int().min(0), clock: z.int().min(0) })
// As Yjs writes a place in a text
const Place = z.strictObject({
  type: z.null(),
  tname: ProblemId.nullable(),
  item: Id.nullable(),
  assoc: z.int(),
})
const Caret = z.strictObject({
  user: z.strictObject({ name: z.string(), color: z.string(), author: z.number() }).optional(),
  cursor: z.strictObject({ anchor: Place, head: Place }).nullish(),
})

/** Whether `member` shows nothing but a caret of their own, under the name and color that the room knows. */
function isOwnCaret(shown: AwarenessPresence, member: Member, codeId: string): boolean {
  return Object.entries(shown).every(([docId, editors]) =>
    Object.entries(editors).every(([author, state]) => {
      const caret = Caret.safeParse(state)
      if (docId !== codeId || author !== String(member.author) || !caret.success) return false
      const { name, color } = caret.data.user ?? member
      return name === member.name && color === member.color
    }),
  )
}

/** People may change their name, but not to someone else's, and nothing besides it. */
function mayBecome(meta: Member, member: Member, others: readonly Member[]): boolean {
  const onlyNameChanges = z.strictObject({
    name: Name,
    color: z.literal(member.color),
    author: z.literal(member.author),
  })
  return onlyNameChanges.safeParse(meta).success && isFree(meta.name, others)
}

/** Takes out of the code what isn't text, on which editors freeze, and what is too long to run, before anyone gets it. */
function keepUsable(doc: Y.Doc): void {
  for (const { id } of PROBLEMS) {
    const code = codeOf(doc, id)
    code.observe(({ delta }) => {
      let index = 0
      for (const { retain = 0, insert = '' } of delta) {
        index += retain
        if (typeof insert === 'string') index += insert.length
        else code.delete(index, 1)
      }
      if (code.length > CODE_MAX) code.delete(CODE_MAX, code.length - CODE_MAX)
    })
  }
}
