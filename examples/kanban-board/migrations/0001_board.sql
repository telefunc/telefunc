-- Also run by the Worker on an empty database (`ensureSchema()`), so every statement can run twice.
CREATE TABLE IF NOT EXISTS boards (
  id TEXT PRIMARY KEY,
  revision INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS tasks (
  board_id TEXT NOT NULL REFERENCES boards (id),
  id TEXT NOT NULL,
  code TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 1,
  title TEXT NOT NULL,
  description TEXT NOT NULL DEFAULT '',
  status TEXT NOT NULL,
  priority TEXT NOT NULL,
  assignee TEXT NOT NULL DEFAULT '',
  tags TEXT NOT NULL DEFAULT '[]',
  created_at INTEGER NOT NULL,
  PRIMARY KEY (board_id, id)
);

-- The demo tasks: "Reset demo tasks" copies them. No board ID a visitor can send starts with "_".
INSERT OR IGNORE INTO boards (id) VALUES ('_template'), ('public');

INSERT OR IGNORE INTO tasks (board_id, id, code, title, description, status, priority, assignee, tags, created_at) VALUES
  ('_template', 'tf-101', 'TF-101', 'Stream board updates to every viewer', 'End the board read with .live() so each open tab fetches it again after a write.', 'done', 'high', 'Ada', '["live","d1"]', 1),
  ('_template', 'tf-102', 'TF-102', 'Validate every argument with shield()', 'Zod schemas bound titles, descriptions, tags and board IDs before a handler runs.', 'done', 'urgent', 'Linus', '["security"]', 2),
  ('_template', 'tf-103', 'TF-103', 'Show who is on the board', 'Room participants with a server-assigned animal name and color.', 'in_review', 'medium', 'Grace', '["room","presence"]', 3),
  ('_template', 'tf-104', 'TF-104', 'Live cursors and drag ghosts', 'Publish pointer positions on a lossy track; peers see the card you drag.', 'in_review', 'high', 'Ada', '["room","ux"]', 4),
  ('_template', 'tf-105', 'TF-105', 'Optimistic moves that never flicker', 'Keep the local change until the live snapshot reaches the revision the write returned.', 'in_progress', 'urgent', 'Margaret', '["ux"]', 5),
  ('_template', 'tf-106', 'TF-106', 'Cap each board at 40 tasks', 'Enforce the cap inside the insert itself, so concurrent creates can''t pass it.', 'in_progress', 'medium', 'Linus', '["d1","guardrails"]', 6),
  ('_template', 'tf-107', 'TF-107', 'Rate-limit writes per visitor', '30 writes a minute per visitor, counted in each Worker isolate; cursor moves don''t count.', 'backlog', 'medium', '', '["guardrails"]', 7),
  ('_template', 'tf-108', 'TF-108', 'Keyboard alternative to dragging', 'Change the status in the task dialog to move a card without a pointer.', 'backlog', 'low', 'Grace', '["a11y"]', 8),
  ('_template', 'tf-109', 'TF-109', 'Dark mode', 'A toggle in the header, remembered per browser.', 'backlog', 'low', '', '["ux"]', 9),
  ('_template', 'tf-110', 'TF-110', 'Deploy to Cloudflare Workers', 'Create the D1 database, apply this migration remotely, then wrangler deploy.', 'backlog', 'high', 'Margaret', '["deploy"]', 10);

INSERT INTO tasks (board_id, id, code, title, description, status, priority, assignee, tags, created_at)
  SELECT 'public', id, code, title, description, status, priority, assignee, tags, created_at FROM tasks
  WHERE board_id = '_template' AND NOT EXISTS (SELECT 1 FROM tasks WHERE board_id = 'public');
