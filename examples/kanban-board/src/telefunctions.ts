export { telefunctions }
export type { Telefunctions }

import { Abort, shield } from 'telefunc'
import { Room } from '@telefunc/room'
import { eq } from 'drizzle-orm'
import { z } from 'zod'
import { BoardId, Cursor, MAX_TASKS, TaskFields, TaskId } from './board'
import { boards, db, deleteTask, ensureSchema, insertTask, moveTask, resetTasks, tasks, updateTask } from './db'
import { assertCanWrite, assertClean } from './guardrails'

type Telefunctions = typeof telefunctions
type Participant = { name: string; color: string }

const Version = z.number().int().positive()
const Task = z.object(TaskFields).strict()

const telefunctions = {
  getBoard: shield(BoardId, async (boardId) => {
    await ensureSchema()
    return await db
      .select({ revision: boards.revision, task: tasks })
      .from(boards)
      .leftJoin(tasks, eq(tasks.boardId, boards.id))
      .where(eq(boards.id, boardId))
      .orderBy(tasks.createdAt, tasks.id)
      .live()
  }),

  joinBoard: shield(BoardId, async (boardId) => {
    const room = await Room.getOrCreate<{}, Participant, Cursor>(`kanban:${boardId}`)
    Room.guard(room, {
      onBeforePublish: (_from, message, { track }) => {
        if (track !== 'cursor' || !Cursor.safeParse(message).success) throw Abort()
      },
    })
    // At random: two tabs joining at once see the same names taken.
    const taken = new Set(room.getParticipants().map((participant) => participant.meta.name))
    const free = ANIMALS.filter(({ name }) => !taken.has(name))
    const choices = free.length > 0 ? free : ANIMALS
    const animal = choices[Math.floor(Math.random() * choices.length)]!
    const me = await room.join({ meta: animal })
    return { room, me }
  }),

  createTask: shield({ boardId: BoardId, id: TaskId, task: Task }, async ({ boardId, id, task }) => {
    assertCanWrite()
    assertClean(task)
    const revision = await insertTask(boardId, id, task)
    if (revision === undefined)
      throw Abort(`This board is full (max ${MAX_TASKS} tasks). Delete a task or start a new private board.`)
    return revision
  }),

  editTask: shield(
    { boardId: BoardId, id: TaskId, version: Version, task: Task },
    async ({ boardId, id, version, task }) => {
      assertCanWrite()
      assertClean(task)
      return orConflict(await updateTask(boardId, id, version, task))
    },
  ),

  moveTask: shield(
    { boardId: BoardId, id: TaskId, version: Version, status: TaskFields.status },
    async ({ boardId, id, version, status }) => {
      assertCanWrite()
      return orConflict(await moveTask(boardId, id, version, status))
    },
  ),

  deleteTask: shield({ boardId: BoardId, id: TaskId }, async ({ boardId, id }) => {
    assertCanWrite()
    return orConflict(await deleteTask(boardId, id))
  }),

  resetBoard: shield(BoardId, async (boardId) => {
    assertCanWrite()
    return await resetTasks(boardId)
  }),
}

function orConflict(revision: number | undefined): number {
  if (revision === undefined) throw Abort('Someone else changed or deleted this task first. Your change was not saved.')
  return revision
}

const ANIMALS: Participant[] = [
  { name: 'Wise Zebra', color: '#6366f1' },
  { name: 'Happy Otter', color: '#0ea5e9' },
  { name: 'Jolly Tiger', color: '#f97316' },
  { name: 'Eager Lynx', color: '#10b981' },
  { name: 'Calm Jaguar', color: '#e11d48' },
  { name: 'Swift Giraffe', color: '#eab308' },
  { name: 'Proud Moth', color: '#a855f7' },
  { name: 'Happy Heron', color: '#14b8a6' },
  { name: 'Clever Fox', color: '#ef4444' },
  { name: 'Bright Owl', color: '#84cc16' },
  { name: 'Kind Panda', color: '#ec4899' },
  { name: 'Nimble Koala', color: '#3b82f6' },
]
