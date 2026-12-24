-- UP
-- Every chunk write sets written_at_drift, but no earlier migration added it,
-- so a schema built only by migrations rejected all writes.
SET LOCAL lock_timeout = '5s';
ALTER TABLE {schema}.{prefix}chunks
    ADD COLUMN IF NOT EXISTS written_at_drift DOUBLE PRECISION DEFAULT 0.0;

-- DOWN
-- Deliberately keeps the column. Auto-created schemas had it before this
-- migration, their CREATE TABLE IF NOT EXISTS would not add it back, and no
-- store can write without it.
SELECT 1;
