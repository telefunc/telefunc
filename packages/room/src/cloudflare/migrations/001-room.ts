export { roomSchema }

const roomSchema = `
  CREATE TABLE IF NOT EXISTS head
    (id INTEGER PRIMARY KEY CHECK (id = 1), rev TEXT NOT NULL, inc TEXT, state TEXT NOT NULL, config BLOB NOT NULL,
     lease_id TEXT, lease_until INTEGER, expires_at INTEGER);
  CREATE TABLE IF NOT EXISTS gen (inc TEXT PRIMARY KEY) WITHOUT ROWID;
  CREATE TABLE IF NOT EXISTS cell
    (inc TEXT NOT NULL, key TEXT NOT NULL, bytes BLOB NOT NULL, version INTEGER NOT NULL,
     lapses_at INTEGER, PRIMARY KEY (inc, key)) WITHOUT ROWID;
  CREATE TABLE IF NOT EXISTS expiring_cell
    (inc TEXT NOT NULL, key TEXT NOT NULL, bytes BLOB NOT NULL, expires_at INTEGER NOT NULL, PRIMARY KEY (inc, key))
    WITHOUT ROWID;
  CREATE INDEX IF NOT EXISTS expiring_cell_expires_at ON expiring_cell(expires_at);
  CREATE TABLE IF NOT EXISTS rt_manifest
    (inc TEXT NOT NULL, lane_key TEXT NOT NULL, track TEXT, size INTEGER NOT NULL, seq INTEGER NOT NULL,
     ts INTEGER NOT NULL, owner TEXT, PRIMARY KEY (inc, lane_key)) WITHOUT ROWID;
  CREATE INDEX IF NOT EXISTS rt_manifest_track ON rt_manifest(inc, track, lane_key);
  CREATE TABLE IF NOT EXISTS rt_chunk
    (inc TEXT NOT NULL, lane_key TEXT NOT NULL, i INTEGER NOT NULL, bytes BLOB NOT NULL,
     PRIMARY KEY (inc, lane_key, i));
  CREATE TABLE IF NOT EXISTS handoff
    (inc TEXT NOT NULL, seq INTEGER NOT NULL, lane_key TEXT NOT NULL, ts INTEGER NOT NULL, payload BLOB NOT NULL,
     resume_at INTEGER NOT NULL, PRIMARY KEY (inc, lane_key, seq)) WITHOUT ROWID;
  CREATE TABLE IF NOT EXISTS join_answer
    (scope TEXT PRIMARY KEY, inc TEXT NOT NULL, commit_seq INTEGER, answer BLOB NOT NULL, lost TEXT,
     kept_until INTEGER NOT NULL) WITHOUT ROWID;
  CREATE INDEX IF NOT EXISTS join_answer_kept_until ON join_answer(kept_until);
  CREATE TABLE IF NOT EXISTS listing
    (id INTEGER PRIMARY KEY CHECK (id = 1), room_id TEXT NOT NULL, inc_tag TEXT, bucket TEXT NOT NULL,
     version INTEGER NOT NULL, due_at INTEGER);
`
