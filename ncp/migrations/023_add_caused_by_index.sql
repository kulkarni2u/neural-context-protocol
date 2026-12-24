-- UP
-- Every chunk write looks up its derivation children by caused_by.
SET LOCAL lock_timeout = '5s';
CREATE INDEX IF NOT EXISTS {prefix}idx_chunks_caused_by
    ON {schema}.{prefix}chunks(caused_by) WHERE caused_by IS NOT NULL;

-- DOWN
DROP INDEX IF EXISTS {schema}.{prefix}idx_chunks_caused_by;
