export { boards, tasks, starterTasks }

import { integer, real, sqliteTable, text } from 'drizzle-orm/sqlite-core'
import type { Priority, Status, Task } from './board'

const boards = sqliteTable('boards', {
  id: text('id').primaryKey(),
  name: text('name').notNull().default('Board'),
  usedAt: integer('used_at').notNull(),
})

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
  url: text('url').notNull().default(''),
  yjsState: text('yjs_state').notNull().default(''),
  position: real('position').notNull(),
  createdAt: integer('created_at').notNull(),
  deletedAt: integer('deleted_at'),
})

type Card = [Status, string, string, Priority, string, string?]

const launch: Card[] = [
  [
    'backlog',
    'Photograph the summer collection',
    'Mia',
    'high',
    'Studio',
    'Book the courtyard for Thursday morning. Bring the linen samples.',
  ],
  ['backlog', 'Gift cards for the online store', 'Kai', 'medium', 'Store'],
  ['backlog', 'Print thank-you notes', 'Ava', 'low', 'Packaging'],
  ['backlog', 'Plan the launch dinner', 'Leo', 'medium', 'Events'],
  [
    'in_progress',
    'Build the lookbook',
    'Leo',
    'high',
    'Design',
    'Start with the three coastal shots. Keep a full spread for the striped set.',
  ],
  ['in_progress', 'Write the launch email', 'Mia', 'medium', 'Editorial'],
  [
    'in_progress',
    'Test checkout on mobile',
    'Kai',
    'urgent',
    'Store',
    'Check the discount code with express shipping and local pickup.',
  ],
  ['in_review', 'Proof the care labels', 'Ava', 'high', 'Packaging'],
  [
    'in_review',
    'Size guide for linen shirts',
    'Leo',
    'medium',
    'Design',
    'Add measurements for the relaxed fit in both inches and centimeters.',
  ],
  ['done', 'Confirm fabric colors', 'Mia', 'high', 'Studio'],
  ['done', 'Reserve the pop-up space', 'Ava', 'medium', 'Events', 'The space on Grove Street is ours for the weekend.'],
  ['done', 'Update shipping rates', 'Kai', 'low', 'Store'],
]

function starterTasks(boardId: string): Task[] {
  const now = Date.now()
  return launch.map(([status, title, assignee, priority, tag, description = ''], i) => ({
    boardId,
    id: crypto.randomUUID(),
    code: `SL-${101 + i}`,
    title,
    description,
    status,
    priority,
    assignee,
    tags: [tag],
    url: '',
    position: (i + 1) * 1000,
    createdAt: now + i,
  }))
}
