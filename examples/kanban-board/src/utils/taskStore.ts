export { insertTask, saveTaskEdit }

import { Abort } from 'telefunc'
import type { liveDrizzle } from '@telefunc/live/drizzle/sqlite'
import { and, eq, sql } from 'drizzle-orm'
import type { drizzle } from 'drizzle-orm/d1'
import { MAX_TASKS, type TaskInput } from '../board'
import { tasks } from '../schema'

type TaskDb = ReturnType<typeof liveDrizzle<ReturnType<typeof drizzle>>>
type TaskRow = typeof tasks.$inferSelect

const MAX_EDIT_RETRIES = 6

/** Atomically enforces the per-board task cap and allocates the next `TF-<n>` code in a single D1 statement. */
async function insertTask(db: TaskDb, boardId: string, id: string, input: TaskInput): Promise<void> {
  const now = Date.now()
  const inserted = await db.all<{ id: string }>(sql`
    INSERT INTO tasks (id, board_id, code, title, description, status, priority, assignee, tags, url, yjs_state, position, created_at)
    SELECT
      ${id},
      ${boardId},
      'TF-' || (
        COALESCE(
          MAX(
            CASE
              WHEN code GLOB 'TF-[0-9]*' AND NOT SUBSTR(code, 4) GLOB '*[^0-9]*'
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
    HAVING COUNT(*) < ${MAX_TASKS}
    RETURNING id
  `)
  if (inserted.length === 0) {
    throw Abort(`This board is full (max ${MAX_TASKS} tasks). Delete a task first.`)
  }
}

/** Updates a task conditionally on its read `yjsState`, re-reading and re-merging on concurrent edits so text is never lost. */
async function saveTaskEdit(db: TaskDb, id: string, buildPatch: (current: TaskRow) => Partial<TaskRow>): Promise<void> {
  for (let attempt = 0; attempt < MAX_EDIT_RETRIES; attempt += 1) {
    const [current] = await db.select().from(tasks).where(eq(tasks.id, id))
    if (!current) throw Abort('This task was deleted or reset.')
    const patch = buildPatch(current)
    const updated = await db
      .update(tasks)
      .set(patch)
      .where(and(eq(tasks.id, id), eq(tasks.yjsState, current.yjsState)))
      .returning({ id: tasks.id })
    if (updated.length > 0) return
  }
  throw Abort('This task was updated by someone else while saving. Try again.')
}
