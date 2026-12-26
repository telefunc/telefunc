// What a browser may send, checked on the server. The browser imports only the types.
export { GameId, VisitorKey, Request, Drawing, PenPosition }
export type { Shape, Mark }

import { z } from 'zod'
import { CANVAS, COLORS, SIZES } from '../shared'
import { LIMITS } from './limits'

/** Too long to guess, as whoever knows it can join. */
const GameId = z.string().regex(/^[a-z0-9]{20}$/)
const VisitorKey = z.uuid()

const turn = z.int().positive()
const color = z.int().min(0).lt(COLORS.length)
const x = z.int().min(0).max(CANVAS.width)
const y = z.int().min(0).max(CANVAS.height)

/** `points` holds x and y in turn. */
const line = z.strictObject({
  type: z.literal('line'),
  id: z.int().min(0),
  color,
  size: z.int().min(0).lt(SIZES.length),
  points: z
    .array(z.int().min(0).max(CANVAS.width))
    .min(2)
    .max(LIMITS.valuesPerMark)
    .refine((values) => values.length % 2 === 0),
})
const fill = z.strictObject({ type: z.literal('fill'), color, x, y })
const clear = z.strictObject({ type: z.literal('clear') })
const undo = z.strictObject({ type: z.literal('undo') })

type Shape = z.infer<typeof line> | z.infer<typeof fill> | z.infer<typeof clear>

const Mark = z.discriminatedUnion('type', [
  line.extend({ turn }),
  fill.extend({ turn }),
  clear.extend({ turn }),
  undo.extend({ turn }),
])
type Mark = z.infer<typeof Mark>

/** What the artist publishes on the track `drawing`. */
const Drawing = z.strictObject({ mark: Mark })

/** The artist's presence. */
const PenPosition = z.strictObject({ x, y })

/** What people type: without control characters, or marks that turn the text around or pile up. */
const typed = (max: number) =>
  z
    .string()
    .max(max * 2)
    .transform((text) =>
      text
        .normalize('NFC')
        .replace(/\p{C}/gu, '')
        .replace(/(\p{M})\p{M}+/gu, '$1')
        .trim(),
    )
    .pipe(z.string().min(1).max(max))

/** What a player sends to the host. */
const Request = z.discriminatedUnion('type', [
  z.strictObject({ type: z.literal('catchUp') }),
  z.strictObject({ type: z.literal('choose'), word: z.string().max(40) }),
  z.strictObject({ type: z.literal('guess'), text: typed(LIMITS.guess) }),
  z.strictObject({ type: z.literal('rename'), name: typed(LIMITS.name) }),
  z.strictObject({ type: z.literal('pictures') }),
  z.strictObject({ type: z.literal('ready') }),
])
type Request = z.infer<typeof Request>
