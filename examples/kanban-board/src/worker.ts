export { TelefuncDurableObject, worker as default }
export type { Telefunctions }

import { env } from 'cloudflare:workers'
import { Abort, shield } from 'telefunc'
import { Telefunc } from 'telefunc/cloudflare'
import { liveDrizzle } from '@telefunc/live/drizzle/sqlite'
import { Room } from '@telefunc/room'
import '@telefunc/yjs/server'
import { eq, getTableColumns, inArray, lt, max } from 'drizzle-orm'
import { drizzle } from 'drizzle-orm/d1'
import * as Y from 'yjs'
import { z } from 'zod'
import { ANIMALS, BOARD_KEPT_MS, HTTP_URL, LIMITS, MAX_TAGS, PRIORITIES, STATUSES, type BoardPresence } from './board'
import { assertCanWrite, assertClean } from './utils/guardrails'
import { starterTasks, tasks } from './schema'
import { applyTaskDoc, encodeTaskDoc, readTaskText, seedTaskDoc } from './utils/taskDoc'
import { insertTask, saveTaskEdit } from './utils/taskStore'

type Telefunctions = typeof telefunctions

const db = () => liveDrizzle(drizzle(env.DB))

// Whoever knows it can open the board, so it can't be guessed.
const boardId = z.string().uuid()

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

const taskEdit = task.partial().required({ title: true, description: true })

// Exclude binary Yjs snapshots from board list reads; `openTask` loads them on demand.
const { yjsState: _yjsState, ...boardColumns } = getTableColumns(tasks)

const telefunctions = {
  // Everyone gets a board of their own, and shares it with its link.
  openBoard: shield(boardId.optional(), async (id) => {
    if (id && (await isKept(id))) return id
    assertCanWrite()
    const newId = crypto.randomUUID()
    const [first, ...others] = insertStarterTasks(newId)
    await db().batch([first, ...others])
    return newId
  }),

  // Live SQL read: tabs viewing this board refetch automatically when a write changes its rows.
  getTasks: shield(boardId, (boardId) =>
    db()
      .select(boardColumns)
      .from(tasks)
      .where(eq(tasks.boardId, boardId))
      .orderBy(tasks.position, tasks.createdAt, tasks.id)
      .live(),
  ),

  // Realtime room on Durable Objects: powers avatars, cursors, drag previews, and card editing badges.
  joinBoard: shield(boardId, async (boardId) => {
    const room = await Room.getOrCreate<{}, {}, never, BoardPresence>(`kanban:${boardId}`)
    Room.allow(room, { presence: true })
    const me = await room.join({ identity: randomAnimal() })
    return { room, me }
  }),

  // Collaborative rich-text editor: return a native Y.Doc and @telefunc/yjs syncs it across tabs and DOs.
  openTask: shield(z.string().max(64), async (id) => {
    const [row] = await db().select().from(tasks).where(eq(tasks.id, id))
    if (!row) throw Abort('This task was deleted or reset.')
    const doc = new Y.Doc({ guid: `kanban:${row.boardId}:${row.id}` })
    seedTaskDoc(doc, row)
    return doc
  }),

  createTask: shield({ boardId, id: z.string().uuid(), task }, async ({ boardId, id, task: input }) => {
    assertCanWrite()
    assertClean(input)
    await insertTask(db(), boardId, id, input)
  }),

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

  resetBoard: shield(boardId, async (boardId) => {
    assertCanWrite()
    await db().batch([db().delete(tasks).where(eq(tasks.boardId, boardId)), ...insertStarterTasks(boardId)])
  }),
}

async function isKept(boardId: string): Promise<boolean> {
  const rows = await db().select({ id: tasks.id }).from(tasks).where(eq(tasks.boardId, boardId)).limit(1)
  return rows.length > 0
}

function insertStarterTasks(boardId: string) {
  const rows = starterTasks(boardId)
  // Cloudflare D1 caps one SQL statement at 100 bound parameters; batch 5 rows per INSERT.
  const inserts = []
  for (let i = 0; i < rows.length; i += 5)
    inserts.push(
      db()
        .insert(tasks)
        .values(rows.slice(i, i + 5)),
    )
  return inserts
}

/** Deletes the boards that got no new task for a day. */
async function deleteOldBoards(): Promise<void> {
  const database = drizzle(env.DB)
  const old = database
    .select({ boardId: tasks.boardId })
    .from(tasks)
    .groupBy(tasks.boardId)
    .having(lt(max(tasks.createdAt), Date.now() - BOARD_KEPT_MS))
  await database.delete(tasks).where(inArray(tasks.boardId, old))
}

function randomAnimal(): string {
  return ANIMALS[Math.floor(Math.random() * ANIMALS.length)]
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
  // The cron trigger in `wrangler.jsonc`
  scheduled: deleteOldBoards,
}
