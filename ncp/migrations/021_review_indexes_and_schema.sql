-- UP
-- Review parity migration: bring older migrated Postgres schemas into parity
-- with PGVECTOR_SCHEMA_TEMPLATE and add missing query/calibration indexes.
-- All statements are idempotent so databases created from the inline template
-- or from migrations 001..020 converge on the same shape.

CREATE TABLE IF NOT EXISTS {schema}.{prefix}embedding_cost_log (
    id BIGSERIAL PRIMARY KEY,
    pipeline_id TEXT,
    op TEXT NOT NULL,
    char_count INTEGER NOT NULL,
    estimated_tokens INTEGER NOT NULL,
    logged_at DOUBLE PRECISION NOT NULL
);

CREATE INDEX IF NOT EXISTS {prefix}idx_embedding_cost_pipeline
    ON {schema}.{prefix}embedding_cost_log (pipeline_id, logged_at);

CREATE TABLE IF NOT EXISTS {schema}.{prefix}drift_history (
    session_id TEXT NOT NULL,
    turn INTEGER NOT NULL,
    drift_score DOUBLE PRECISION NOT NULL,
    ts DOUBLE PRECISION NOT NULL
);

CREATE INDEX IF NOT EXISTS {prefix}idx_drift_session
    ON {schema}.{prefix}drift_history (session_id, turn);

ALTER TABLE {schema}.{prefix}cost_log
    ADD COLUMN IF NOT EXISTS cost_source TEXT NOT NULL DEFAULT 'measured';

ALTER TABLE {schema}.{prefix}outcome_applications
    ADD COLUMN IF NOT EXISTS applied_step DOUBLE PRECISION NOT NULL DEFAULT 1.0;

ALTER TABLE {schema}.{prefix}whispers
    ADD COLUMN IF NOT EXISTS in_reply_to TEXT;
ALTER TABLE {schema}.{prefix}whispers
    ADD COLUMN IF NOT EXISTS thread_id TEXT;
ALTER TABLE {schema}.{prefix}whispers
    ADD COLUMN IF NOT EXISTS task_id TEXT;

CREATE INDEX IF NOT EXISTS {prefix}idx_outcomes_consumed
    ON {schema}.{prefix}outcomes (consumed);
CREATE INDEX IF NOT EXISTS {prefix}idx_chunks_superseded_by
    ON {schema}.{prefix}chunks (superseded_by)
    WHERE superseded_by IS NOT NULL;
CREATE INDEX IF NOT EXISTS {prefix}idx_whispers_thread
    ON {schema}.{prefix}whispers (pipeline_id, thread_id);
CREATE INDEX IF NOT EXISTS {prefix}idx_whispers_task
    ON {schema}.{prefix}whispers (pipeline_id, task_id);
CREATE INDEX IF NOT EXISTS {prefix}idx_conscious_pipeline_agent
    ON {schema}.{prefix}conscious_log (pipeline_id, agent_id, logged_at);

-- DOWN
DROP INDEX IF EXISTS {schema}.{prefix}idx_conscious_pipeline_agent;
DROP INDEX IF EXISTS {schema}.{prefix}idx_whispers_task;
DROP INDEX IF EXISTS {schema}.{prefix}idx_whispers_thread;
DROP INDEX IF EXISTS {schema}.{prefix}idx_chunks_superseded_by;
DROP INDEX IF EXISTS {schema}.{prefix}idx_outcomes_consumed;
ALTER TABLE {schema}.{prefix}whispers DROP COLUMN IF EXISTS task_id;
ALTER TABLE {schema}.{prefix}whispers DROP COLUMN IF EXISTS thread_id;
ALTER TABLE {schema}.{prefix}whispers DROP COLUMN IF EXISTS in_reply_to;
ALTER TABLE {schema}.{prefix}outcome_applications DROP COLUMN IF EXISTS applied_step;
ALTER TABLE {schema}.{prefix}cost_log DROP COLUMN IF EXISTS cost_source;
DROP INDEX IF EXISTS {schema}.{prefix}idx_drift_session;
DROP TABLE IF EXISTS {schema}.{prefix}drift_history;
DROP INDEX IF EXISTS {schema}.{prefix}idx_embedding_cost_pipeline;
DROP TABLE IF EXISTS {schema}.{prefix}embedding_cost_log;
