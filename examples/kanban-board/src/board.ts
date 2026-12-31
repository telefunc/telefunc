// What the server and the browser share: the shape of a task, its bounds, and the names of the participants.
export {
  STATUSES,
  STATUS_LABELS,
  PRIORITIES,
  PRIORITY_LABELS,
  MAX_TASKS,
  BOARD_KEPT_MS,
  MAX_TAGS,
  LIMITS,
  COLLAPSE_WHITESPACE,
  HTTP_URL,
  ANIMALS,
  animalColors,
  initials,
  linkHost,
}
export type { Status, Priority, Task, TaskInput, TaskEditInput, Cursor, BoardPresence, CaretMeta, Peer }

const STATUSES = ['backlog', 'in_progress', 'in_review', 'done'] as const
const PRIORITIES = ['low', 'medium', 'high', 'urgent'] as const
const MAX_TASKS = 40
/** Counted from when someone last opened or changed the board */
const BOARD_KEPT_MS = 24 * 60 * 60 * 1000
const MAX_TAGS = 5
const LIMITS = { title: 80, description: 500, assignee: 40, url: 200, tag: 20 } as const
const COLLAPSE_WHITESPACE = /\s+/g
const HTTP_URL = /^https?:\/\//i
const WWW_PREFIX = /^www\./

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

/** The title and the description are edited together, in the task's document. */
type TaskEditInput = Partial<Omit<TaskInput, 'title' | 'description'>>

type Task = TaskInput & {
  id: string
  boardId: string
  code: string
  position: number
  createdAt: number
}

/** Pointer position: `x` encodes column index plus 0..1 width fraction, `y` is CSS pixels from the column top. */
type Cursor = { x: number; y: number }

/** Ephemeral room presence shared per participant: live cursor, dragged card, and active issue editor. */
type BoardPresence = {
  cursor?: Cursor
  draggingId?: string
  /** The grab point within the card, or where it landed while the live query catches up. */
  drag?: { grab: Cursor } | Pick<Task, 'id' | 'status' | 'position'>
  editing?: { taskId: string }
}

/** What the server says of a participant, shown beside their caret. */
type CaretMeta = { name: string; color: string; ink: string }

/** One connected participant with its display colors. */
type Peer = { id: string; name: string; color: string; ink: string }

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
  return ANIMAL_COLORS[name]
}

function initials(name: string): string {
  return name
    .split(' ')
    .map((word) => word[0])
    .join('')
}

function linkHost(url: string): string {
  try {
    const host = new URL(url).hostname.replace(WWW_PREFIX, '')
    return host === 'github.com' ? 'GitHub' : host || 'Link'
  } catch {
    return 'Link'
  }
}
