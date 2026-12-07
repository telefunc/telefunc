export { telefunctions }
export type { Telefunctions }

import { Abort, shield } from 'telefunc'
import { Room } from '@telefunc/room'
import { eq } from 'drizzle-orm'
import { z } from 'zod'
import { ANIMALS, BoardId, Cursor, MAX_TASKS, TaskFields, TaskId } from './board'
import { boards, db, deleteTask, ensureSchema, insertTask, moveTask, resetTasks, tasks, updateTask } from './db'
import { assertCanWrite, assertClean } from './guardrails'

type Telefunctions = typeof telefunctions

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
