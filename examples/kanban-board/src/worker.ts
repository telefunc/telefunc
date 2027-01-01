export { worker as default }
export type { Telefunctions }

import { env } from 'cloudflare:workers'
import { Abort, config, shield } from 'telefunc'
import { Telefunc } from 'telefunc/cloudflare'
import { liveDrizzle } from '@telefunc/live/drizzle/sqlite'
import { Room } from '@telefunc/room'
import { Doc } from '@telefunc/yjs'
import '@telefunc/yjs/server'
import { and, eq, getTableColumns, isNotNull, isNull, lt, notInArray, sql } from 'drizzle-orm'
import { drizzle } from 'drizzle-orm/d1'
import { z } from 'zod'
import {
  BOARD_FULL,
  BOARD_KEPT_MS,
  HTTP_URL,
  LIMITS,
  MAX_TAGS,
  MAX_TASKS,
  PRIORITIES,
  STATUSES,
  guestColors,
  type BoardPresence,
  type CaretMeta,
} from './board'
import { guests } from './guests'
import { assertCanWrite, assertClean, isClean } from './utils/guardrails'
import { boards, starterTasks, tasks } from './schema'
import { insertTask, loadTaskDoc, saveTaskDoc } from './utils/taskStore'

type Telefunctions = typeof telefunctions

// Far more than a card needs
config.maxPayloadSize = '64k'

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

const personName = z.string().trim().min(1).max(LIMITS.person).refine(isClean)
const person = z.strictObject({ name: personName, color: z.string(), ink: z.literal('#fff') })

// Exclude the documents from board list reads; `openTask` loads them on demand.
const { yjsState: _yjsState, deletedAt: _deletedAt, ...boardColumns } = getTableColumns(tasks)

const telefunctions = {
  // Everyone gets a board of their own, and shares it with its link.
  openBoard: shield(boardId.optional(), async (id) => {
    if (id) {
      if (await keepBoard(id)) return id
      throw Abort(BOARD_GONE)
    }
    assertCanWrite()
    const newId = crypto.randomUUID()
    const board = { id: newId, name: 'Summer launch', usedAt: Date.now() }
    await db().batch([db().insert(boards).values(board), ...insertStarterTasks(newId)])
    return newId
  }),

  getName: shield(boardId, (id) => db().select({ name: boards.name }).from(boards).where(eq(boards.id, id)).live()),

  renameBoard: shield({ id: boardId, name: z.string().trim().min(1).max(LIMITS.name) }, async ({ id, name }) => {
    assertCanWrite()
    assertClean(name)
    const updated = await db().update(boards).set({ name, usedAt: Date.now() }).where(eq(boards.id, id)).returning()
    if (updated.length === 0) throw Abort(BOARD_GONE)
  }),

  // Live SQL read: tabs viewing this board refetch automatically when a write changes its rows.
  getTasks: shield(boardId, (boardId) =>
    db()
      .select(boardColumns)
      .from(tasks)
      .where(and(eq(tasks.boardId, boardId), isNull(tasks.deletedAt)))
      .orderBy(tasks.position, tasks.createdAt, tasks.id)
      .live(),
  ),

  // Realtime room on Durable Objects: powers avatars, cursors, drag previews, and card editing badges.
  joinBoard: shield({ boardId, name: personName.optional() }, async ({ boardId, name }) => {
    const room = await openRoom(boardId)
    Room.allow(room, {
      presence: true,
      meta: (from, meta) => person.safeParse(meta).success && from.meta?.color === meta.color,
    })
    return { room, me: await joinAsGuest(room, name) }
  }),

  // Collaborative rich-text editor: a Yjs document in the board's room, synced across tabs and DOs, and saved to D1.
  openTask: shield(z.string().max(64), async (id) => {
    const boardId = await boardOf(id)
    if (!boardId) throw Abort('This task was deleted or reset.')
    const doc = await Doc.open({
      room: await openRoom(boardId),
      name: id,
      load: () => loadTaskDoc(db(), id),
      save: async (bytes) => {
        await saveTaskDoc(db(), id, bytes)
        await keepBoard(boardId)
      },
    })
    Doc.allow(doc, { edit: true })
    return doc
  }),

  createTask: shield(
    { boardId, id: z.string().regex(/^[0-9a-f]{32}$/), task },
    async ({ boardId, id, task: input }) => {
      await assertBoardWritable(boardId)
      assertClean(input.title, input.description, input.assignee, ...input.tags)
      await insertTask(db(), boardId, id, input)
    },
  ),

  editTask: shield({ boardId, id: z.string().max(64), task: taskEdit }, async ({ boardId, id, task: input }) => {
    await assertBoardWritable(boardId)
    assertClean(input.assignee ?? '', ...(input.tags ?? []))
    const edited = await db()
      .update(tasks)
      .set(input)
      .where(and(taskOf(boardId, id), isNull(tasks.deletedAt)))
      .returning({ id: tasks.id })
    if (edited.length === 0) throw Abort('This task was deleted or reset.')
  }),

  moveTask: shield(
    { boardId, id: z.string().max(64), status: z.enum(STATUSES), position: z.number().finite() },
    async ({ boardId, id, status, position }) => {
      await assertBoardWritable(boardId)
      await db().update(tasks).set({ status, position }).where(taskOf(boardId, id))
    },
  ),

  deleteTask: shield({ boardId, id: z.string().max(64) }, async ({ boardId, id }) => {
    await assertBoardWritable(boardId)
    await closeTaskDocs(boardId, [id])
    await db().update(tasks).set({ deletedAt: Date.now() }).where(taskOf(boardId, id))
  }),

  restoreTask: shield({ boardId, id: z.string().max(64) }, async ({ boardId, id }) => {
    await assertBoardWritable(boardId)
    const database = db()
    const active = database.$count(tasks, and(eq(tasks.boardId, boardId), isNull(tasks.deletedAt)))
    const [task] = await database
      .update(tasks)
      .set({ deletedAt: sql`CASE WHEN ${active} < ${MAX_TASKS} THEN NULL ELSE deleted_at END` })
      .where(and(taskOf(boardId, id), isNotNull(tasks.deletedAt)))
      .returning({ deletedAt: tasks.deletedAt })
    if (!task) throw Abort('This task was deleted or reset.')
    if (task.deletedAt !== null) throw Abort(BOARD_FULL)
  }),

  resetBoard: shield(boardId, async (boardId) => {
    await assertBoardWritable(boardId)
    const old = await db().select({ id: tasks.id }).from(tasks).where(eq(tasks.boardId, boardId))
    await closeTaskDocs(
      boardId,
      old.map(({ id }) => id),
    )
    await db().batch([db().delete(tasks).where(eq(tasks.boardId, boardId)), ...insertStarterTasks(boardId)])
  }),
}

const BOARD_GONE = 'This board has expired. Boards are kept for a day after their last visit.'

const roomId = (boardId: string) => `kanban:${boardId}`

function openRoom(boardId: string) {
  return Room.getOrCreate<{}, CaretMeta, never, BoardPresence>(roomId(boardId))
}

/** Each guest is one person, also when two people come at the same moment. */
async function joinAsGuest(room: Awaited<ReturnType<typeof openRoom>>, name?: string) {
  const taken = new Set(room.getParticipants().map((person) => person.identity))
  for (const guest of guests) {
    if (taken.has(guest)) continue
    const meta = { name: name ?? guest, ...guestColors(guest) }
    const me = await room.join({ identity: guest, unique: 'reject', meta })
    if (me) return me
  }
  const guest = `Guest ${room.count + 1}`
  return room.join({ identity: guest, meta: { name: name ?? guest, ...guestColors(guest) } })
}

const taskOf = (boardId: string, id: string) => and(eq(tasks.id, id), eq(tasks.boardId, boardId))

async function boardOf(taskId: string): Promise<string | undefined> {
  const isTask = and(eq(tasks.id, taskId), isNull(tasks.deletedAt))
  const [task] = await db().select({ boardId: tasks.boardId }).from(tasks).where(isTask)
  return task?.boardId
}

/** Counts the write, and keeps the board for another day. */
async function assertBoardWritable(boardId: string): Promise<void> {
  assertCanWrite()
  if (!(await keepBoard(boardId))) throw Abort(BOARD_GONE)
}

/** Keeps the board for another day. False if there is no such board, or no longer. */
async function keepBoard(boardId: string): Promise<boolean> {
  const kept = await db().update(boards).set({ usedAt: Date.now() }).where(eq(boards.id, boardId)).returning()
  return kept.length > 0
}

/** Closes the documents for everyone who has them open. */
async function closeTaskDocs(boardId: string, ids: string[]): Promise<void> {
  await Promise.all(ids.map((id) => Doc.close({ room: roomId(boardId), name: id })))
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

/** Deletes the boards that nobody used for a day. */
async function deleteOldBoards(): Promise<void> {
  const database = drizzle(env.DB)
  await database.batch([
    database.delete(boards).where(lt(boards.usedAt, Date.now() - BOARD_KEPT_MS)),
    database.delete(tasks).where(notInArray(tasks.boardId, database.select({ id: boards.id }).from(boards))),
  ])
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
