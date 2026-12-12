-- Fractional card ordering within each column (reordering writes one row).
ALTER TABLE tasks ADD COLUMN position REAL NOT NULL DEFAULT 0;
UPDATE tasks SET position = created_at * 1000 WHERE position = 0;
