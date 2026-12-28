-- UP
-- How far each project's consistency sidecar got, kept outside the sidecar so
-- that an older copy of it can be told apart.
SET LOCAL lock_timeout = '5s';
CREATE TABLE IF NOT EXISTS {schema}.{prefix}sidecar_witness (
    project TEXT PRIMARY KEY,
    record TEXT NOT NULL
);

-- DOWN
DROP TABLE IF EXISTS {schema}.{prefix}sidecar_witness;
