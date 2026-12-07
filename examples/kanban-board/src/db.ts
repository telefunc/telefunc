export { db, boards, tasks, ensureSchema, insertTask, updateTask, moveTask, deleteTask, resetTasks }

import { env } from 'cloudflare:workers'
import { drizzle } from 'drizzle-orm/d1'
import { integer, primaryKey, sqliteTable, text } from 'drizzle-orm/sqlite-core'
import { liveDrizzle } from '@telefunc/live/drizzle'
import { MAX_TASKS, type Priority, type Status, type TaskInput } from './board'
import migration from '../migrations/0001_board.sql?raw'

const SQL_COMMENT = /^--.*$/gm
const SQL_STATEMENT_SEPARATOR = /;\s*$/m

const boards = sqliteTable('boards', {
  id: text('id').primaryKey(),
  revision: integer('revision').notNull(),
})

const tasks = sqliteTable(
  'tasks',
  {
    boardId: text('board_id').notNull(),
    id: text('id').notNull(),
    code: text('code').notNull(),
    version: integer('version').notNull(),
    title: text('title').notNull(),
    description: text('description').notNull(),
    status: text('status').$type<Status>().notNull(),
    priority: text('priority').$type<Priority>().notNull(),
    assignee: text('assignee').notNull(),
    tags: text('tags', { mode: 'json' }).$type<string[]>().notNull(),
    createdAt: integer('created_at').notNull(),
  },
  (table) => [primaryKey({ columns: [table.boardId, table.id] })],
)

// One for the whole isolate: the session Durable Objects in it share it.
const db = liveDrizzle(drizzle(env.DB))
const d1 = db.$client

let schema: Promise<void> | undefined
/** Creates the tables on an empty database (`vite dev`), then only reads: a write refetches every reader. */
function ensureSchema(): Promise<void> {
  schema ??= createSchema().catch((err) => {
    schema = undefined
    throw err
  })
  return schema
}
async function createSchema() {
  const { results } = await d1
    .prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name IN ('boards', 'tasks')")
    .all()
  if (results.length === 2) return
  const statements = migration
    .replace(SQL_COMMENT, '')
    .split(SQL_STATEMENT_SEPARATOR)
    .filter((statement) => statement.trim())
  await d1.batch(statements.map((statement) => d1.prepare(statement)))
}

// Each write is one batch: its task statement and revision bump check the same condition, so both apply or neither.

const HAS_ROOM = `(SELECT COUNT(*) FROM tasks WHERE board_id = ?) < ${MAX_TASKS}`
const IS_CURRENT = 'board_id = ? AND id = ? AND version = ?'

/** Moves the board's revision on when a task matches `where`. */
function bump(boardId: string, where: string, ...values: unknown[]): D1PreparedStatement {
  return d1
    .prepare(
      `UPDATE boards SET revision = revision + 1 WHERE id = ? AND EXISTS (SELECT 1 FROM tasks WHERE ${where}) RETURNING revision`,
    )
    .bind(boardId, ...values)
}

/** Adds a task unless the board is full; returns the board's new revision, or `undefined` when it's full. */
async function insertTask(boardId: string, id: string, task: TaskInput): Promise<number | undefined> {
  return await commit(
    d1
      .prepare(
        `INSERT INTO boards (id, revision) SELECT ?, 1 WHERE ${HAS_ROOM}
         ON CONFLICT (id) DO UPDATE SET revision = revision + 1 RETURNING revision`,
      )
      .bind(boardId, boardId),
    d1
      .prepare(
        `INSERT INTO tasks (board_id, id, code, title, description, status, priority, assignee, tags, created_at)
         SELECT ?, ?, 'TF-' || (SELECT COALESCE(MAX(CAST(SUBSTR(code, 4) AS INTEGER)), 100) + 1 FROM tasks WHERE board_id = ?),
           ?, ?, ?, ?, ?, ?, ? WHERE ${HAS_ROOM}`,
      )
      .bind(boardId, id, boardId, ...fieldValues(task), Date.now(), boardId),
  )
}

/** Replaces the fields of a task still at `version`; returns the board's new revision, or `undefined` when someone
 *  else changed or deleted it first. */
async function updateTask(boardId: string, id: string, version: number, task: TaskInput): Promise<number | undefined> {
  return await commit(
    bump(boardId, IS_CURRENT, boardId, id, version),
    d1
      .prepare(
        `UPDATE tasks SET title = ?, description = ?, status = ?, priority = ?, assignee = ?, tags = ?,
         version = version + 1 WHERE ${IS_CURRENT}`,
      )
      .bind(...fieldValues(task), boardId, id, version),
  )
}

/** Moves a task still at `version` to `status`; returns as `updateTask()`. */
async function moveTask(boardId: string, id: string, version: number, status: Status): Promise<number | undefined> {
  return await commit(
    bump(boardId, IS_CURRENT, boardId, id, version),
    d1
      .prepare(`UPDATE tasks SET status = ?, version = version + 1 WHERE ${IS_CURRENT}`)
      .bind(status, boardId, id, version),
  )
}

/** Deletes a task; returns the board's new revision, or `undefined` when it was already gone. */
async function deleteTask(boardId: string, id: string): Promise<number | undefined> {
  return await commit(
    bump(boardId, 'board_id = ? AND id = ?', boardId, id),
    d1.prepare('DELETE FROM tasks WHERE board_id = ? AND id = ?').bind(boardId, id),
  )
}

/** Replaces the board's tasks with the demo tasks, under new IDs: an edit of a task from before fails. */
async function resetTasks(boardId: string): Promise<number> {
  const prefix = crypto.randomUUID().slice(0, 8)
  const revision = await commit(
    d1
      .prepare(
        'INSERT INTO boards (id) VALUES (?) ON CONFLICT (id) DO UPDATE SET revision = revision + 1 RETURNING revision',
      )
      .bind(boardId),
    d1.prepare('DELETE FROM tasks WHERE board_id = ?').bind(boardId),
    d1
      .prepare(
        `INSERT INTO tasks (board_id, id, code, title, description, status, priority, assignee, tags, created_at)
         SELECT ?, ? || '-' || id, code, title, description, status, priority, assignee, tags, created_at
         FROM tasks WHERE board_id = '_template'`,
      )
      .bind(boardId, prefix),
  )
  return revision!
}

function fieldValues(task: TaskInput) {
  return [task.title, task.description, task.status, task.priority, task.assignee, JSON.stringify(task.tags)]
}

/** Runs the statements as one transaction; returns the revision the first one returned. */
async function commit(revision: D1PreparedStatement, ...writes: D1PreparedStatement[]): Promise<number | undefined> {
  // A write can come before the first read has created the tables.
  await ensureSchema()
  const [result] = await d1.batch<{ revision: number }>([revision, ...writes])
  return result!.results[0]?.revision
}
