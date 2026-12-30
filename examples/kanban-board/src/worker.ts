export { worker as default }
export type { Telefunctions }

import { env } from 'cloudflare:workers'
import { Abort, shield } from 'telefunc'
import { Telefunc } from 'telefunc/cloudflare'
import { liveDrizzle } from '@telefunc/live/drizzle/sqlite'
import { Room } from '@telefunc/room'
import { Doc } from '@telefunc/yjs'
import '@telefunc/yjs/server'
import { eq, getTableColumns, inArray, lt, max } from 'drizzle-orm'
import { drizzle } from 'drizzle-orm/d1'
import * as Y from 'yjs'
import { z } from 'zod'
import {
  ANIMALS,
  BOARD_KEPT_MS,
  HTTP_URL,
  LIMITS,
  MAX_TAGS,
  PRIORITIES,
  STATUSES,
  animalColors,
  type BoardPresence,
  type CaretMeta,
} from './board'
import { assertCanWrite, assertClean } from './utils/guardrails'
import { starterTasks, tasks } from './schema'
import { insertTask, loadTaskDoc, saveTaskDoc } from './utils/taskStore'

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
})

const taskEdit = task.omit({ title: true, description: true }).partial()

/** Far more than a task needs, and what a D1 row can hold */
const MAX_DOC_BYTES = 64 * 1024

// Exclude the documents from board list reads; `openTask` loads them on demand.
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
    const room = await openRoom(boardId)
    Room.allow(room, { presence: true })
    const name = randomAnimal()
    const me = await room.join({ identity: name, meta: { name, ...animalColors(name) } })
    return { room, me }
  }),

  // Collaborative rich-text editor: a Yjs document in the board's room, synced across tabs and DOs, and saved to D1.
  openTask: shield(z.string().max(64), async (id) => {
    const boardId = await boardOf(id)
    if (!boardId) throw Abort('This task was deleted or reset.')
    const doc = await Doc.open({
      room: await openRoom(boardId),
      name: id,
      load: () => loadTaskDoc(db(), id),
      save: (bytes) => saveTaskDoc(db(), id, bytes),
    })
    Doc.allow(doc, { edit: () => Y.encodeStateAsUpdate(doc).byteLength < MAX_DOC_BYTES })
    return doc
  }),

  createTask: shield({ boardId, id: z.string().uuid(), task }, async ({ boardId, id, task: input }) => {
    assertCanWrite()
    assertClean(input.title, input.description, input.assignee, ...input.tags)
    await insertTask(db(), boardId, id, input)
  }),

  editTask: shield({ id: z.string().max(64), task: taskEdit }, async ({ id, task: input }) => {
    assertCanWrite()
    assertClean(input.assignee ?? '', ...(input.tags ?? []))
    const edited = await db().update(tasks).set(input).where(eq(tasks.id, id)).returning({ id: tasks.id })
    if (edited.length === 0) throw Abort('This task was deleted or reset.')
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
    const boardId = await boardOf(id)
    if (!boardId) return
    // For everyone who has it open
    await Doc.close({ room: roomId(boardId), name: id })
    await db().delete(tasks).where(eq(tasks.id, id))
  }),

  resetBoard: shield(boardId, async (boardId) => {
    assertCanWrite()
    await db().batch([db().delete(tasks).where(eq(tasks.boardId, boardId)), ...insertStarterTasks(boardId)])
  }),
}

const roomId = (boardId: string) => `kanban:${boardId}`

function openRoom(boardId: string) {
  return Room.getOrCreate<{}, CaretMeta, never, BoardPresence>(roomId(boardId))
}

async function boardOf(taskId: string): Promise<string | undefined> {
  const [task] = await db().select({ boardId: tasks.boardId }).from(tasks).where(eq(tasks.id, taskId))
  return task?.boardId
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

const telefunc = new Telefunc({
  telefunctions,
  context: (request) => ({ visitorKey: request.headers.get('cf-connecting-ip') ?? 'local' }),
})

// Keeps the live connections
export const TelefuncDurableObject = telefunc.TelefuncDurableObject

const worker = {
  async fetch(request: Request, env: Env) {
    return (await telefunc.serve({ request })) ?? env.ASSETS.fetch(request)
  },
  // The cron trigger in `wrangler.jsonc`
  scheduled: deleteOldBoards,
}
