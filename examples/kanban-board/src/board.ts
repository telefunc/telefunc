// What the server and the browser share: the shape of a task, the bounds both of them check, and the names of the
// participants.
export {
  STATUSES,
  STATUS_LABELS,
  PRIORITIES,
  PRIORITY_LABELS,
  MAX_TASKS,
  MAX_TAGS,
  BoardId,
  TaskId,
  TaskFields,
  Cursor,
  ANIMALS,
  animalColors,
}
export type { Status, Priority, Task, TaskInput }

import { z } from 'zod'

const STATUSES = ['backlog', 'in_progress', 'in_review', 'done'] as const
const PRIORITIES = ['low', 'medium', 'high', 'urgent'] as const
const MAX_TASKS = 40
const MAX_TAGS = 5
const BOARD_ID_PATTERN = /^[a-z0-9][a-z0-9-]{2,39}$/
const TASK_ID_PATTERN = /^[a-z0-9-]{1,64}$/

type Status = (typeof STATUSES)[number]
type Priority = (typeof PRIORITIES)[number]

const STATUS_LABELS: Record<Status, string> = {
  backlog: 'Backlog',
  in_progress: 'In progress',
  in_review: 'In review',
  done: 'Done',
}
const PRIORITY_LABELS: Record<Priority, string> = { low: 'Low', medium: 'Medium', high: 'High', urgent: 'Urgent' }

/** `public`, or the ID of a private board. */
const BoardId = z
  .string()
  .trim()
  .toLowerCase()
  .regex(BOARD_ID_PATTERN, 'Board IDs are 3 to 40 lowercase letters, digits and dashes.')
const TaskId = z.string().regex(TASK_ID_PATTERN)

const TaskFields = {
  title: z.string().trim().min(1, 'Give the task a title.').max(80, 'Keep the title under 80 characters.'),
  description: z.string().trim().max(500, 'Keep the description under 500 characters.'),
  status: z.enum(STATUSES),
  priority: z.enum(PRIORITIES),
  assignee: z.string().trim().max(40, 'Keep the assignee under 40 characters.'),
  tags: z
    .array(z.string().trim().min(1).max(20, 'Keep each tag under 20 characters.'))
    .max(MAX_TAGS, `Use at most ${MAX_TAGS} tags.`)
    .transform((tags) => [...new Set(tags)]),
}
type TaskInput = z.infer<z.ZodObject<typeof TaskFields>>

type Task = TaskInput & { id: string; code: string; version: number; createdAt: number }

/** Where a participant's pointer is, and the task it drags. Each quarter of `x` is a column, in `STATUSES` order; the
 *  rest of `x`, and `y`, go from 0 to 1 across and down that column. */
const Cursor = z
  .object({ x: z.number().min(0).max(1), y: z.number().min(0).max(1), draggingId: TaskId.nullable() })
  .strict()
type Cursor = z.infer<typeof Cursor>

const WHITE = '#ffffff'
const BLACK = '#09090b'
/** Each participant's color, and the text color readable on it (4.5:1 or more). */
const ANIMAL_COLORS: Record<string, { color: string; ink: string }> = {
  'Wise Zebra': { color: '#4f46e5', ink: WHITE },
  'Happy Otter': { color: '#0ea5e9', ink: BLACK },
  'Jolly Tiger': { color: '#f97316', ink: BLACK },
  'Eager Lynx': { color: '#10b981', ink: BLACK },
  'Calm Jaguar': { color: '#e11d48', ink: WHITE },
  'Swift Giraffe': { color: '#eab308', ink: BLACK },
  'Proud Moth': { color: '#a855f7', ink: BLACK },
  'Happy Heron': { color: '#14b8a6', ink: BLACK },
  'Clever Fox': { color: '#ef4444', ink: BLACK },
  'Bright Owl': { color: '#84cc16', ink: BLACK },
  'Kind Panda': { color: '#ec4899', ink: BLACK },
  'Nimble Koala': { color: '#3b82f6', ink: BLACK },
}
/** The names the server gives the participants of a board's room. */
const ANIMALS = Object.keys(ANIMAL_COLORS)

function animalColors(name: string): { color: string; ink: string } {
  return ANIMAL_COLORS[name]!
}
