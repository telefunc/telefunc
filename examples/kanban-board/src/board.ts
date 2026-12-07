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
  animalColor,
}
export type { Status, Priority, Task, TaskInput }

import { z } from 'zod'

const STATUSES = ['backlog', 'in_progress', 'in_review', 'done'] as const
const PRIORITIES = ['low', 'medium', 'high', 'urgent'] as const
const MAX_TASKS = 40
const MAX_TAGS = 5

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
  .regex(/^[a-z0-9][a-z0-9-]{2,39}$/, 'Board IDs are 3 to 40 lowercase letters, digits and dashes.')
const TaskId = z.string().regex(/^[a-z0-9-]{1,64}$/)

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

/** Where a participant's pointer is on the board, from 0 to 1 across and down, and the task it drags. */
const Cursor = z
  .object({ x: z.number().min(0).max(1), y: z.number().min(0).max(1), draggingId: TaskId.nullable() })
  .strict()
type Cursor = z.infer<typeof Cursor>

const ANIMAL_COLORS: Record<string, string> = {
  'Wise Zebra': '#6366f1',
  'Happy Otter': '#0ea5e9',
  'Jolly Tiger': '#f97316',
  'Eager Lynx': '#10b981',
  'Calm Jaguar': '#e11d48',
  'Swift Giraffe': '#eab308',
  'Proud Moth': '#a855f7',
  'Happy Heron': '#14b8a6',
  'Clever Fox': '#ef4444',
  'Bright Owl': '#84cc16',
  'Kind Panda': '#ec4899',
  'Nimble Koala': '#3b82f6',
}
/** The names the server gives the participants of a board's room. */
const ANIMALS = Object.keys(ANIMAL_COLORS)

function animalColor(name: string): string {
  return ANIMAL_COLORS[name]!
}
