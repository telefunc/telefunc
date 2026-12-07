export { telefunctions }
export type { Telefunctions }

import { Abort, shield } from 'telefunc'
import { Room } from '@telefunc/room'
import { eq } from 'drizzle-orm'
import { z } from 'zod'
import { ANIMALS, Cursor, MAX_TAGS, MAX_TASKS, PRIORITIES, STATUSES } from './board'
import { boards, db, deleteTask, insertTask, moveTask, resetTasks, tasks, updateTask } from './db'
import { assertCanWrite, assertClean } from './guardrails'

type Telefunctions = typeof telefunctions

const BOARD_ID = /^[a-z0-9][a-z0-9-]{2,39}$/
const TASK_ID = /^[a-z0-9-]{1,64}$/

const taskSchema = z
  .object({
    title: z.string().trim().min(1).max(80),
    description: z.string().trim().max(500),
    status: z.enum(STATUSES),
    priority: z.enum(PRIORITIES),
    assignee: z.string().trim().max(40),
    tags: z
      .array(z.string().trim().min(1).max(20))
      .max(MAX_TAGS)
      .transform((tags) => [...new Set(tags)]),
  })
  .strict()

const telefunctions = {
  getBoard: shield(z.string().trim().toLowerCase().regex(BOARD_ID), async (boardId) =>
    db
      .select({ revision: boards.revision, task: tasks })
      .from(boards)
      .leftJoin(tasks, eq(tasks.boardId, boards.id))
      .where(eq(boards.id, boardId))
      .orderBy(tasks.createdAt, tasks.id)
      .live(),
  ),

  joinBoard: shield(z.string().trim().toLowerCase().regex(BOARD_ID), async (boardId) => {
    const room = await Room.getOrCreate<{}, {}, Cursor>(`kanban:${boardId}`)
    Room.guard(room, {
      onBeforePublish: (_from, message, { track }) => {
        if (track !== 'cursor' || !Cursor.safeParse(message).success) throw Abort()
      },
    })
    // At random: two tabs joining at once see the same names taken.
    const taken = new Set(room.getParticipants().map((participant) => participant.identity))
    const free = ANIMALS.filter((name) => !taken.has(name))
    const choices = free.length > 0 ? free : ANIMALS
    // The name is the participant's identity: unlike its meta, the browser can't change it.
    const me = await room.join({ identity: choices[Math.floor(Math.random() * choices.length)]! })
    return { room, me }
  }),

  createTask: shield(
    {
      boardId: z.string().trim().toLowerCase().regex(BOARD_ID),
      id: z.string().regex(TASK_ID),
      task: taskSchema,
    },
    async ({ boardId, id, task }) => {
      assertCanWrite()
      assertClean(task)
      const revision = await insertTask(boardId, id, task)
      if (revision === undefined)
        throw Abort(`This board is full (max ${MAX_TASKS} tasks). Delete a task or start a new private board.`)
      return revision
    },
  ),

  editTask: shield(
    {
      boardId: z.string().trim().toLowerCase().regex(BOARD_ID),
      id: z.string().regex(TASK_ID),
      version: z.number().int().positive(),
      task: taskSchema,
    },
    async ({ boardId, id, version, task }) => {
      assertCanWrite()
      assertClean(task)
      return orConflict(await updateTask(boardId, id, version, task))
    },
  ),

  moveTask: shield(
    {
      boardId: z.string().trim().toLowerCase().regex(BOARD_ID),
      id: z.string().regex(TASK_ID),
      version: z.number().int().positive(),
      status: z.enum(STATUSES),
    },
    async ({ boardId, id, version, status }) => {
      assertCanWrite()
      return orConflict(await moveTask(boardId, id, version, status))
    },
  ),

  deleteTask: shield(
    {
      boardId: z.string().trim().toLowerCase().regex(BOARD_ID),
      id: z.string().regex(TASK_ID),
    },
    async ({ boardId, id }) => {
      assertCanWrite()
      return orConflict(await deleteTask(boardId, id))
    },
  ),

  resetBoard: shield(z.string().trim().toLowerCase().regex(BOARD_ID), async (boardId) => {
    assertCanWrite()
    return await resetTasks(boardId)
  }),
}

function orConflict(revision: number | undefined): number {
  if (revision === undefined) throw Abort('Someone else changed or deleted this task first. Your change was not saved.')
  return revision
}
