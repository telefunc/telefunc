-- A deleted task stays until its board goes, so that its deletion can be undone
ALTER TABLE tasks ADD COLUMN deleted_at INTEGER;
