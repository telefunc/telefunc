// What the server and the browser share: the shape of a task, its bounds, and the names of the participants.
export {
  STATUSES,
  STATUS_LABELS,
  PRIORITIES,
  PRIORITY_LABELS,
  MAX_TASKS,
  BOARD_FULL,
  BOARD_KEPT_MS,
  MAX_TAGS,
  LIMITS,
  COLLAPSE_WHITESPACE,
  HTTP_URL,
  moveTo,
  guestColors,
  initials,
  linkHost,
}
export type { Status, Priority, Task, Place, TaskInput, TaskEditInput, Cursor, Drag, BoardPresence, CaretMeta, Peer }

import { guests, colors } from './guests'

const STATUSES = ['backlog', 'in_progress', 'in_review', 'done'] as const
const PRIORITIES = ['low', 'medium', 'high', 'urgent'] as const
const MAX_TASKS = 40
const BOARD_FULL = `This board is full (max ${MAX_TASKS} tasks). Delete a task first.`
/** Counted from when someone last opened or changed the board */
const BOARD_KEPT_MS = 24 * 60 * 60 * 1000
const MAX_TAGS = 5
const LIMITS = { name: 48, person: 24, title: 80, description: 500, assignee: 40, url: 200, tag: 20 } as const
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

/** Where a card is on the board. */
type Place = Pick<Task, 'id' | 'status' | 'position'>

/** Pointer position: `x` encodes column index plus 0..1 width fraction, `y` is CSS pixels from the column top. */
type Cursor = { x: number; y: number }

/** Where a drop would put a card. `grab` is the point within the card that the pointer holds, until it's dropped. */
type Drag = Place & { grab?: Cursor }

/** Ephemeral room presence shared per participant: live cursor, moved cards, and active issue editor. */
type BoardPresence = {
  cursor?: Cursor
  /** The card in the hand, and the dropped ones that aren't saved yet. */
  drags?: Drag[]
  editing?: { taskId: string }
}

/** What the server says of a participant, shown beside their caret. */
type CaretMeta = { name: string; color: string; ink: string }

/** One connected participant with its display colors. */
type Peer = { id: string; name: string; color: string; ink: string }

/** The tasks in their order once a card is at `place`. */
function moveTo(tasks: Task[], { id, status, position }: Place): Task[] {
  const moved = tasks.map((task) => {
    if (task.id !== id) return task
    return { ...task, status, position }
  })
  return moved.sort((a, b) => a.position - b.position || a.createdAt - b.createdAt)
}

function guestColors(name: string) {
  const index = Math.max(0, guests.indexOf(name))
  return { color: colors[index % colors.length], ink: '#fff' }
}

function initials(name: string): string {
  return name
    .split(' ')
    .map((word) => word[0])
    .join('')
    .slice(0, 2)
}

function linkHost(url: string): string {
  try {
    const host = new URL(url).hostname.replace(WWW_PREFIX, '')
    if (host === 'github.com') return 'GitHub'
    return host || 'Link'
  } catch {
    return 'Link'
  }
}
