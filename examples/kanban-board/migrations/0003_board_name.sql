-- Existing boards keep all their cards. Only new boards start with the launch plan.
ALTER TABLE boards ADD COLUMN name TEXT NOT NULL DEFAULT 'Board';
