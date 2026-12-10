// What the server and the browser share: the shape of a task, its bounds, and the names of the participants.
export { STATUSES, STATUS_LABELS, PRIORITIES, PRIORITY_LABELS, MAX_TASKS, MAX_TAGS, ANIMALS, animalColors }
export type { Status, Priority, Task, TaskInput, Cursor, BoardPresence }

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

type TaskInput = {
  title: string
  description: string
  status: Status
  priority: Priority
  assignee: string
  tags: string[]
  url: string
}

type Task = TaskInput & { id: string; boardId: string; code: string; position: number; createdAt: number }

/** Where a participant's pointer is on the board. Each quarter of `x` is a column, in `STATUSES` order; the rest of `x`
 *  goes from 0 to 1 across that column, and `y` is CSS pixels from the column's top so crossing between columns of
 *  different heights never jumps vertically. */
type Cursor = { x: number; y: number }

/** Ephemeral room presence shared per participant: live cursor and any task card currently being dragged. */
type BoardPresence = { cursor?: Cursor; draggingId?: string }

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
