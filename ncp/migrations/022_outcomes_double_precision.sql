-- UP
-- Upgrade outcomes.weight and outcomes.created_at from REAL (float4) to
-- DOUBLE PRECISION so Unix epoch timestamps retain sub-second precision.
-- One statement rewrites the table once; the lock timeout stops a busy table
-- from queueing every other query behind the waiting ALTER (rerun if it fires).
SET LOCAL lock_timeout = '5s';
ALTER TABLE {schema}.{prefix}outcomes
    ALTER COLUMN weight TYPE DOUBLE PRECISION USING weight::DOUBLE PRECISION,
    ALTER COLUMN created_at TYPE DOUBLE PRECISION USING created_at::DOUBLE PRECISION;

-- DOWN
SET LOCAL lock_timeout = '5s';
ALTER TABLE {schema}.{prefix}outcomes
    ALTER COLUMN created_at TYPE REAL USING created_at::REAL,
    ALTER COLUMN weight TYPE REAL USING weight::REAL;
