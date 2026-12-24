-- UP
-- Upgrade outcomes.weight and outcomes.created_at from REAL (float4) to
-- DOUBLE PRECISION so Unix epoch timestamps retain sub-second precision.
ALTER TABLE {schema}.{prefix}outcomes
    ALTER COLUMN weight TYPE DOUBLE PRECISION USING weight::DOUBLE PRECISION;
ALTER TABLE {schema}.{prefix}outcomes
    ALTER COLUMN created_at TYPE DOUBLE PRECISION USING created_at::DOUBLE PRECISION;

-- DOWN
ALTER TABLE {schema}.{prefix}outcomes
    ALTER COLUMN created_at TYPE REAL USING created_at::REAL;
ALTER TABLE {schema}.{prefix}outcomes
    ALTER COLUMN weight TYPE REAL USING weight::REAL;
