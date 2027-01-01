export { directorySchema }

const directorySchema = `
  CREATE TABLE room
    (room_id TEXT PRIMARY KEY, inc_tag TEXT, version INTEGER NOT NULL, unlisted_at INTEGER) WITHOUT ROWID;
  CREATE INDEX room_listed ON room (room_id) WHERE inc_tag IS NOT NULL;
  CREATE INDEX room_unlisted ON room (unlisted_at) WHERE inc_tag IS NULL;
`
