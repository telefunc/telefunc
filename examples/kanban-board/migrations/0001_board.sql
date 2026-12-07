-- The tasks table and the public board's demo tasks (src/schema.ts has the same tasks for "Reset").
CREATE TABLE IF NOT EXISTS tasks (
  id TEXT PRIMARY KEY,
  board_id TEXT NOT NULL,
  code TEXT NOT NULL,
  title TEXT NOT NULL,
  description TEXT NOT NULL,
  status TEXT NOT NULL,
  priority TEXT NOT NULL,
  assignee TEXT NOT NULL,
  tags TEXT NOT NULL,
  created_at INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS tasks_board_id ON tasks (board_id);

INSERT OR IGNORE INTO tasks (id, board_id, code, title, description, status, priority, assignee, tags, created_at) VALUES
  ('tf-101', 'public', 'TF-101', 'Stream board updates to every viewer', 'End the board read with .live() so each open tab fetches it again after a write.', 'done', 'high', 'Ada', '["live","d1"]', 1),
  ('tf-102', 'public', 'TF-102', 'Validate every argument with shield()', 'Zod schemas bound titles, descriptions, tags and board IDs before a handler runs.', 'done', 'urgent', 'Linus', '["security"]', 2),
  ('tf-103', 'public', 'TF-103', 'Show who is on the board', 'Room participants with a server-assigned animal name and color.', 'in_review', 'medium', 'Grace', '["room","presence"]', 3),
  ('tf-104', 'public', 'TF-104', 'Live cursors and drag ghosts', 'Publish pointer positions on a lossy track; peers see the card you drag.', 'in_review', 'high', 'Ada', '["room","ux"]', 4),
  ('tf-105', 'public', 'TF-105', 'Optimistic moves', 'Update the TanStack Query cache at once; the live read then brings what D1 committed.', 'in_progress', 'urgent', 'Margaret', '["ux"]', 5),
  ('tf-106', 'public', 'TF-106', 'Cap each board at 40 tasks', 'Count the tasks on the board before inserting a new one.', 'in_progress', 'medium', 'Linus', '["d1","guardrails"]', 6),
  ('tf-107', 'public', 'TF-107', 'Rate-limit writes per visitor', '30 writes a minute per visitor, counted in each Worker isolate; cursor moves are free.', 'backlog', 'medium', '', '["guardrails"]', 7),
  ('tf-108', 'public', 'TF-108', 'Keyboard alternative to dragging', 'Change the status in the task dialog to move a card without a pointer.', 'backlog', 'low', 'Grace', '["a11y"]', 8),
  ('tf-109', 'public', 'TF-109', 'Dark mode', 'A toggle in the header, remembered per browser.', 'backlog', 'low', '', '["ux"]', 9),
  ('tf-110', 'public', 'TF-110', 'Deploy to Cloudflare Workers', 'Create the D1 database, apply this migration remotely, then wrangler deploy.', 'backlog', 'high', 'Margaret', '["deploy"]', 10);
