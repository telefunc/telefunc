export { BoardElement }

import { z } from 'zod'
import { LIMITS } from '../limits'

/**
 * What the server lets onto a board: Excalidraw's shapes, lines and texts, each within limits.
 *
 * Images, files and embedded websites aren't in the list, so nobody can use a board to host them.
 */

const Id = z.string().min(1).max(64)
const Distance = z.number().min(-1_000_000).max(1_000_000)
const Point = z.tuple([Distance, Distance])
const Points = z.array(Point).min(1).max(LIMITS.pointsPerLine)
const Color = z.string().regex(/^#?[\w(),.% -]{1,40}$/)
const Text = z.string().max(LIMITS.textLength)

const Base = z.object({
  id: Id,
  version: z.int().positive(),
  versionNonce: z.int(),
  index: z.string().max(64).nullable(),
  isDeleted: z.boolean(),
  updated: z.number(),
  x: Distance,
  y: Distance,
  width: Distance,
  height: Distance,
  angle: z.number(),
  seed: z.int(),
  strokeColor: Color,
  backgroundColor: Color,
  fillStyle: z.enum(['hachure', 'cross-hatch', 'solid', 'zigzag']),
  strokeWidth: z.number().min(0).max(100),
  strokeStyle: z.enum(['solid', 'dashed', 'dotted']),
  roughness: z.number().min(0).max(10),
  opacity: z.number().min(0).max(100),
  roundness: z.object({ type: z.literal([1, 2, 3]), value: Distance.optional() }).nullable(),
  groupIds: z.array(Id).max(20),
  frameId: Id.nullable(),
  boundElements: z
    .array(z.object({ id: Id, type: z.enum(['arrow', 'text']) }))
    .max(200)
    .nullable(),
  link: z
    .url({ protocol: /^https?$/ })
    .max(2000)
    .nullable()
    .catch(null),
  locked: z.boolean(),
})

const Shape = Base.extend({ type: z.enum(['rectangle', 'diamond', 'ellipse']) })

const Frame = Base.extend({ type: z.literal('frame'), name: Text.nullable() })

const TextElement = Base.extend({
  type: z.literal('text'),
  text: Text,
  originalText: Text,
  fontSize: z.number().positive().max(10_000),
  fontFamily: z.int().positive().max(100),
  textAlign: z.enum(['left', 'center', 'right']),
  verticalAlign: z.enum(['top', 'middle', 'bottom']),
  containerId: Id.nullable(),
  autoResize: z.boolean(),
  lineHeight: z.number().positive().max(10),
})

const Pen = Base.extend({
  type: z.literal('freedraw'),
  points: Points,
  pressures: z.array(z.number()).max(LIMITS.pointsPerLine),
  simulatePressure: z.boolean(),
})

const Binding = z
  .object({ elementId: Id, focus: z.number(), gap: z.number(), fixedPoint: Point.nullable().optional() })
  .nullable()

const Arrowhead = z.string().max(30).nullable()

const Line = Base.extend({
  type: z.enum(['line', 'arrow']),
  points: Points,
  startBinding: Binding,
  endBinding: Binding,
  startArrowhead: Arrowhead,
  endArrowhead: Arrowhead,
  elbowed: z.boolean().optional(),
  fixedSegments: z
    .array(z.object({ start: Point, end: Point, index: z.int() }))
    .max(100)
    .nullish(),
  startIsSpecial: z.boolean().nullish(),
  endIsSpecial: z.boolean().nullish(),
})

const BoardElement = z.discriminatedUnion('type', [Shape, Frame, TextElement, Pen, Line])
type BoardElement = z.infer<typeof BoardElement>
