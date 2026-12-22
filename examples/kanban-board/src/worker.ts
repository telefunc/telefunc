export { TelefuncDurableObject, worker as default }
export type { Telefunctions }

import { env } from 'cloudflare:workers'
import { Abort, shield } from 'telefunc'
import { Telefunc } from 'telefunc/cloudflare'
import { liveDrizzle } from '@telefunc/live/drizzle/sqlite'
import { Room } from '@telefunc/room'
import '@telefunc/yjs/server'
import { eq, getTableColumns } from 'drizzle-orm'
import { drizzle } from 'drizzle-orm/d1'
import * as Y from 'yjs'
import { Awareness } from 'y-protocols/awareness'
import { z } from 'zod'
import { ANIMALS, HTTP_URL, LIMITS, MAX_TAGS, PRIORITIES, STATUSES, animalColors, type BoardPresence } from './board'
import { assertCanWrite, assertClean } from './utils/guardrails'
import { starterTasks, tasks } from './schema'
import { applyTaskDoc, encodeTaskDoc, readTaskText, seedTaskDoc } from './utils/taskDoc'
import { insertTask, saveTaskEdit } from './utils/taskStore'

type Telefunctions = typeof telefunctions

const db = () => liveDrizzle(drizzle(env.DB))

const task = z.object({
  title: z.string().trim().min(1).max(LIMITS.title),
  description: z.string().trim().max(LIMITS.description),
  status: z.enum(STATUSES),
  priority: z.enum(PRIORITIES),
  assignee: z.string().trim().max(LIMITS.assignee),
  tags: z.array(z.string().trim().min(1).max(LIMITS.tag)).max(MAX_TAGS),
  url: z
    .string()
    .trim()
    .max(LIMITS.url)
    .refine((value) => !value || HTTP_URL.test(value), 'Use an http(s) URL.'),
  yjsState: z.string().max(65_536).optional(),
})

const taskEdit = task.partial().extend({
  title: z.string().trim().min(1).max(LIMITS.title),
  description: z.string().trim().max(LIMITS.description),
})

// Exclude binary Yjs snapshots from board list reads; `openTask` loads them on demand.
const { yjsState: _yjsState, ...boardColumns } = getTableColumns(tasks)

const telefunctions = {
  // Live SQL read: tabs viewing this board refetch automatically when a write changes its rows.
  getTasks: shield(z.string().min(1).max(40), (boardId) =>
    db()
      .select(boardColumns)
      .from(tasks)
      .where(eq(tasks.boardId, boardId))
      .orderBy(tasks.position, tasks.createdAt, tasks.id)
      .live(),
  ),

  // Realtime room on Durable Objects: powers avatars, cursors, drag previews, and card editing badges.
  joinBoard: shield(z.string().min(1).max(40), async (boardId) => {
    const room = await Room.getOrCreate<{}, {}, never, BoardPresence>(`kanban:${boardId}`)
    const me = await room.join({ identity: randomAnimal() })
    return { room, me }
  }),

  // Collaborative rich-text editor: return a native Y.Doc + Awareness and @telefunc/yjs syncs them across tabs and DOs.
  openTask: shield(
    { id: z.string().max(64), user: z.enum(ANIMALS as [string, ...string[]]).optional() },
    async ({ id, user }) => {
      const [row] = await db().select().from(tasks).where(eq(tasks.id, id))
      if (!row) throw Abort('This task was deleted or reset.')
      const doc = new Y.Doc({ guid: `kanban:${row.boardId}:${row.id}` })
      seedTaskDoc(doc, row)
      const name = user ?? randomAnimal()
      const awareness = new Awareness(doc)
      awareness.setLocalStateField('user', { name, ...animalColors(name) })
      return { doc, awareness }
    },
  ),

  createTask: shield(
    { boardId: z.string().min(1).max(40), id: z.string().uuid(), task },
    async ({ boardId, id, task: input }) => {
      assertCanWrite()
      assertClean(input)
      await insertTask(db(), boardId, id, input)
    },
  ),

  editTask: shield({ id: z.string().max(64), task: taskEdit }, async ({ id, task: input }) => {
    assertCanWrite()
    await saveTaskEdit(db(), id, (current) => {
      const patch = mergeTaskEdit(current, input)
      assertClean({ ...current, ...patch })
      return patch
    })
  }),

  moveTask: shield(
    { id: z.string().max(64), status: z.enum(STATUSES), position: z.number().finite() },
    async ({ id, status, position }) => {
      assertCanWrite()
      await db().update(tasks).set({ status, position }).where(eq(tasks.id, id))
    },
  ),

  deleteTask: shield(z.string().max(64), async (id) => {
    assertCanWrite()
    await db().delete(tasks).where(eq(tasks.id, id))
  }),

  resetBoard: shield(z.string().min(1).max(40), async (boardId) => {
    assertCanWrite()
    const database = db()
    const rows = starterTasks(boardId)
    // Cloudflare D1 caps one SQL statement at 100 bound parameters; batch 5 rows per INSERT.
    const inserts = []
    for (let i = 0; i < rows.length; i += 5) inserts.push(database.insert(tasks).values(rows.slice(i, i + 5)))
    await database.batch([database.delete(tasks).where(eq(tasks.boardId, boardId)), ...inserts])
  }),
}

function randomAnimal(): string {
  return ANIMALS[Math.floor(Math.random() * ANIMALS.length)]!
}

/** Merges collaborative Yjs text with the stored snapshot and keeps only explicitly edited metadata fields. */
function mergeTaskEdit(current: typeof tasks.$inferSelect, input: z.infer<typeof taskEdit>) {
  const { yjsState, ...fields } = input
  if (!yjsState) return { ...fields, yjsState: '' }
  const merged = new Y.Doc()
  try {
    seedTaskDoc(merged, current)
    applyTaskDoc(merged, yjsState)
    return taskEdit.parse({ ...fields, ...readTaskText(merged), yjsState: encodeTaskDoc(merged) })
  } catch {
    throw Abort('The merged collaborative draft is invalid or exceeds field limits.')
  } finally {
    merged.destroy()
  }
}

const telefunc = new Telefunc({
  telefunctions,
  context: (request) => ({ visitorKey: request.headers.get('cf-connecting-ip') ?? 'local' }),
})

class TelefuncDurableObject extends telefunc.TelefuncDurableObject {}

const worker = {
  async fetch(request: Request, env: Env) {
    return (await telefunc.serve({ request, env })) ?? env.ASSETS.fetch(request)
  },
}
