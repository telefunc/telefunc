export { TelefuncDurableObject, worker as default }
export type { Telefunctions }

import { env } from 'cloudflare:workers'
import { Abort, shield } from 'telefunc'
import { Telefunc } from 'telefunc/cloudflare'
import { liveDrizzle } from '@telefunc/live/drizzle'
import { Room } from '@telefunc/room'
import { eq } from 'drizzle-orm'
import { drizzle } from 'drizzle-orm/d1'
import { z } from 'zod'
import { ANIMALS, MAX_TAGS, MAX_TASKS, PRIORITIES, STATUSES, type Cursor } from './board'
import { assertCanWrite, assertClean } from './guardrails'
import { starterTasks, tasks } from './schema'

type Telefunctions = typeof telefunctions

const db = () => liveDrizzle(drizzle(env.DB))

const task = z.object({
  title: z.string().trim().min(1).max(80),
  description: z.string().trim().max(500),
  status: z.enum(STATUSES),
  priority: z.enum(PRIORITIES),
  assignee: z.string().trim().max(40),
  tags: z.array(z.string().trim().min(1).max(20)).max(MAX_TAGS),
})

const telefunctions = {
  getTasks: shield(z.string().min(1).max(40), (boardId) =>
    db().select().from(tasks).where(eq(tasks.boardId, boardId)).orderBy(tasks.createdAt, tasks.id).live(),
  ),
  joinBoard: shield(z.string().min(1).max(40), async (boardId) => {
    const room = await Room.getOrCreate<{}, {}, Cursor>(`kanban:${boardId}`)
    const me = await room.join({ identity: ANIMALS[Math.floor(Math.random() * ANIMALS.length)]! })
    return { room, me }
  }),
  createTask: shield(
    { boardId: z.string().min(1).max(40), id: z.string().uuid(), task },
    async ({ boardId, id, task }) => {
      assertCanWrite()
      assertClean(task)
      const codes = await db().select({ code: tasks.code }).from(tasks).where(eq(tasks.boardId, boardId))
      if (codes.length >= MAX_TASKS) throw Abort(`This board is full (max ${MAX_TASKS} tasks). Delete a task first.`)
      const code = `TF-${Math.max(100, ...codes.map((row) => Number(row.code.slice(3)))) + 1}`
      await db()
        .insert(tasks)
        .values({ ...task, id, boardId, code, createdAt: Date.now() })
    },
  ),
  editTask: shield({ id: z.string().max(64), task }, async ({ id, task }) => {
    assertCanWrite()
    assertClean(task)
    await db().update(tasks).set(task).where(eq(tasks.id, id))
  }),
  moveTask: shield({ id: z.string().max(64), status: z.enum(STATUSES) }, async ({ id, status }) => {
    assertCanWrite()
    await db().update(tasks).set({ status }).where(eq(tasks.id, id))
  }),
  deleteTask: shield(z.string().max(64), async (id) => {
    assertCanWrite()
    await db().delete(tasks).where(eq(tasks.id, id))
  }),
  resetBoard: shield(z.string().min(1).max(40), async (boardId) => {
    assertCanWrite()
    await db().batch([
      db().delete(tasks).where(eq(tasks.boardId, boardId)),
      db().insert(tasks).values(starterTasks(boardId)),
    ])
  }),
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
