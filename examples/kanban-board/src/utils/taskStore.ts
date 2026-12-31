export { insertTask, loadTaskDoc, saveTaskDoc }

import { Abort } from 'telefunc'
import type { liveDrizzle } from '@telefunc/live/drizzle/sqlite'
import { eq, sql } from 'drizzle-orm'
import type { drizzle } from 'drizzle-orm/d1'
import * as Y from 'yjs'
import { LIMITS, MAX_TASKS, type TaskInput } from '../board'
import { tasks } from '../schema'
import { isClean } from './guardrails'
import { newTaskDoc, readTaskText } from './taskDoc'

type TaskDb = ReturnType<typeof liveDrizzle<ReturnType<typeof drizzle>>>

/** Atomically enforces the per-board task cap and allocates the board’s next code in a single D1 statement. */
async function insertTask(db: TaskDb, boardId: string, id: string, input: TaskInput): Promise<void> {
  const now = Date.now()
  const inserted = await db.all<{ id: string }>(sql`
    INSERT INTO tasks (id, board_id, code, title, description, status, priority, assignee, tags, url, yjs_state, position, created_at)
    SELECT
      ${id},
      ${boardId},
      CASE WHEN MAX(code GLOB 'TF-[0-9]*') THEN 'TF-' ELSE 'SL-' END || (
        COALESCE(
          MAX(
            CASE
              WHEN code GLOB '[A-Z][A-Z]-[0-9]*' AND NOT SUBSTR(code, 4) GLOB '*[^0-9]*'
              THEN CAST(SUBSTR(code, 4) AS INTEGER)
            END
          ),
          100
        ) + 1
      ),
      ${input.title},
      ${input.description},
      ${input.status},
      ${input.priority},
      ${input.assignee},
      ${JSON.stringify(input.tags)},
      ${input.url},
      '',
      ${now},
      ${now}
    FROM tasks
    WHERE board_id = ${boardId}
    HAVING COUNT(*) - COUNT(deleted_at) < ${MAX_TASKS}
    RETURNING id
  `)
  if (inserted.length === 0) {
    throw Abort(`This board is full (max ${MAX_TASKS} tasks). Delete a task first.`)
  }
}

/** The document of a task, or `null` if the task is gone. */
async function loadTaskDoc(db: TaskDb, id: string): Promise<Uint8Array | null> {
  const [task] = await db.select().from(tasks).where(eq(tasks.id, id))
  if (!task) return null
  return task.yjsState ? Uint8Array.fromBase64(task.yjsState) : newTaskDoc(task)
}

/** Stores the document of a task, and its text for the card. */
async function saveTaskDoc(db: TaskDb, id: string, bytes: Uint8Array): Promise<void> {
  const doc = new Y.Doc()
  Y.applyUpdate(doc, bytes)
  const text = readTaskText(doc)
  const title = text.title.slice(0, LIMITS.title) || 'Untitled'
  const description = text.description.slice(0, LIMITS.description)
  await db
    .update(tasks)
    // The card keeps its last clean text
    .set({ yjsState: bytes.toBase64(), ...(isClean(title, description) && { title, description }) })
    .where(eq(tasks.id, id))
}
