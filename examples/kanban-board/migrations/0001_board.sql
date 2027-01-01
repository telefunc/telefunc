CREATE TABLE tasks (
  id TEXT PRIMARY KEY,
  board_id TEXT NOT NULL,
  code TEXT NOT NULL,
  title TEXT NOT NULL,
  description TEXT NOT NULL,
  status TEXT NOT NULL,
  priority TEXT NOT NULL,
  assignee TEXT NOT NULL,
  tags TEXT NOT NULL,
  url TEXT NOT NULL DEFAULT '',
  -- The Yjs document of the title and the description, empty until someone edits them
  yjs_state TEXT NOT NULL DEFAULT '',
  -- Where the card is in its column: moving a card writes one row
  position REAL NOT NULL,
  created_at INTEGER NOT NULL
);

CREATE INDEX tasks_board_id ON tasks (board_id);
