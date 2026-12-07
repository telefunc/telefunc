// What the server and the browser share: the shape of a task, and the bounds both of them check.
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
    .max(MAX_TAGS, `Use at most ${MAX_TAGS} tags.`),
}
type TaskInput = z.infer<z.ZodObject<typeof TaskFields>>

type Task = TaskInput & { id: string; code: string; version: number; createdAt: number }

/** Where a participant's pointer is on the board, from 0 to 1 across and down, and the task it drags. */
const Cursor = z
  .object({ x: z.number().min(0).max(1), y: z.number().min(0).max(1), draggingId: TaskId.nullable() })
  .strict()
type Cursor = z.infer<typeof Cursor>
