ALTER TABLE messages
  ADD archived_at_hash TEXT;

ALTER TABLE messages
ALTER COLUMN hash SET NOT NULL;
