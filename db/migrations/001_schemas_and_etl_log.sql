-- Schemas for the three warehouse layers plus ETL bookkeeping.
-- Apply files in numeric order with: psql -v ON_ERROR_STOP=1 -f <file>
-- Each file records itself in etl.schema_migration, so applying one twice
-- fails on the primary key instead of silently re-running.
BEGIN;

CREATE SCHEMA etl;
CREATE SCHEMA raw;
CREATE SCHEMA stage;
CREATE SCHEMA dwh;

CREATE TABLE etl.schema_migration (
    version     text PRIMARY KEY,
    applied_at  timestamptz NOT NULL DEFAULT now()
);

-- One row per execution of one pipeline step (for example "alpaca_news extract"
-- or "dwh load"). Counts are filled in when the step finishes.
CREATE TABLE etl.run (
    run_id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pipeline          text NOT NULL,
    step              text NOT NULL,
    source_code       text,
    started_at        timestamptz NOT NULL DEFAULT now(),
    finished_at       timestamptz,
    status            text NOT NULL DEFAULT 'running',
    parameters        jsonb NOT NULL DEFAULT '{}'::jsonb,
    records_read      integer CHECK (records_read >= 0),
    records_written   integer CHECK (records_written >= 0),
    records_rejected  integer CHECK (records_rejected >= 0),
    error_message     text,
    CONSTRAINT run_status_valid CHECK (status IN ('running', 'succeeded', 'partial', 'failed')),
    CONSTRAINT run_finish_after_start CHECK (finished_at IS NULL OR finished_at >= started_at),
    -- A run is only finished with a final status, and a final status needs a finish time.
    CONSTRAINT run_finished_consistent CHECK ((status = 'running') = (finished_at IS NULL)),
    CONSTRAINT run_failure_explained CHECK (status NOT IN ('failed', 'partial') OR error_message IS NOT NULL)
);
CREATE INDEX run_pipeline_started_idx ON etl.run (pipeline, step, started_at DESC);

-- Quarantine: records a step refused, kept for review instead of being dropped.
CREATE TABLE etl.rejected_record (
    rejected_id     bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id          bigint NOT NULL REFERENCES etl.run (run_id),
    target_table    text NOT NULL,
    source_code     text,
    source_ref      text,
    reason_code     text NOT NULL,
    reason_detail   text,
    payload         jsonb,
    rejected_at     timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX rejected_record_run_idx ON etl.rejected_record (run_id);
CREATE INDEX rejected_record_reason_idx ON etl.rejected_record (target_table, reason_code);

INSERT INTO etl.schema_migration (version) VALUES ('001_schemas_and_etl_log');
COMMIT;
