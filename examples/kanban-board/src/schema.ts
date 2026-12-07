export { tasks, starterTasks }

import { integer, sqliteTable, text } from 'drizzle-orm/sqlite-core'
import type { Priority, Status, Task } from './board'

const tasks = sqliteTable('tasks', {
  id: text('id').primaryKey(),
  boardId: text('board_id').notNull(),
  code: text('code').notNull(),
  title: text('title').notNull(),
  description: text('description').notNull(),
  status: text('status').$type<Status>().notNull(),
  priority: text('priority').$type<Priority>().notNull(),
  assignee: text('assignee').notNull(),
  tags: text('tags', { mode: 'json' }).$type<string[]>().notNull(),
  createdAt: integer('created_at').notNull(),
})

/** The demo tasks `migrations/0001_board.sql` puts on the public board. */
function starterTasks(boardId: string): Task[] {
  const starters: [string, string, Status, Priority, string, string[]][] = [
    [
      'Stream board updates to every viewer',
      'End the board read with .live() so each open tab fetches it again after a write.',
      'done',
      'high',
      'Ada',
      ['live', 'd1'],
    ],
    [
      'Validate every argument with shield()',
      'Zod schemas bound titles, descriptions, tags and board IDs before a handler runs.',
      'done',
      'urgent',
      'Linus',
      ['security'],
    ],
    [
      'Show who is on the board',
      'Room participants with a server-assigned animal name and color.',
      'in_review',
      'medium',
      'Grace',
      ['room', 'presence'],
    ],
    [
      'Live cursors and drag ghosts',
      'Publish pointer positions on a lossy track; peers see the card you drag.',
      'in_review',
      'high',
      'Ada',
      ['room', 'ux'],
    ],
    [
      'Optimistic moves',
      'Update the TanStack Query cache at once; the live read then brings what D1 committed.',
      'in_progress',
      'urgent',
      'Margaret',
      ['ux'],
    ],
    [
      'Cap each board at 40 tasks',
      'Count the tasks on the board before inserting a new one.',
      'in_progress',
      'medium',
      'Linus',
      ['d1', 'guardrails'],
    ],
    [
      'Rate-limit writes per visitor',
      '30 writes a minute per visitor, counted in each Worker isolate; cursor moves are free.',
      'backlog',
      'medium',
      '',
      ['guardrails'],
    ],
    [
      'Keyboard alternative to dragging',
      'Change the status in the task dialog to move a card without a pointer.',
      'backlog',
      'low',
      'Grace',
      ['a11y'],
    ],
    ['Dark mode', 'A toggle in the header, remembered per browser.', 'backlog', 'low', '', ['ux']],
    [
      'Deploy to Cloudflare Workers',
      'Create the D1 database, apply this migration remotely, then wrangler deploy.',
      'backlog',
      'high',
      'Margaret',
      ['deploy'],
    ],
  ]
  return starters.map(([title, description, status, priority, assignee, tags], i) => ({
    id: crypto.randomUUID(),
    boardId,
    code: `TF-${101 + i}`,
    title,
    description,
    status,
    priority,
    assignee,
    tags,
    createdAt: i + 1,
  }))
}
