CREATE TABLE boards (
  id TEXT PRIMARY KEY,
  used_at INTEGER NOT NULL
);

INSERT INTO boards (id, used_at) SELECT board_id, MAX(created_at) FROM tasks GROUP BY board_id;
