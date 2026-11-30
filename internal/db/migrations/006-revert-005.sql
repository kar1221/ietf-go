ALTER TABLE messages
  DROP COLUMN archived_at_hash;

ALTER TABLE messages
ALTER COLUMN hash DROP NOT NULL;
