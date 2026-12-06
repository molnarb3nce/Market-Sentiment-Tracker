-- Phases 3-7: HF history loading progress, encoding flag, data-quality results,
-- ML experiment tables and read-only views for Power BI.
-- Additive only: no existing column, constraint or row is changed or removed.
BEGIN;

-- One row per dataset file the HF loader has fully processed for a dataset
-- revision. A rerun skips these files, so an interrupted load resumes where it
-- stopped. Files with no candidate rows are recorded here too.
CREATE TABLE etl.hf_file_progress (
    dataset_revision text NOT NULL,
    subset           text NOT NULL,
    file_path        text NOT NULL,
    run_id           bigint NOT NULL REFERENCES etl.run (run_id),
    rows_in_file     bigint NOT NULL CHECK (rows_in_file >= 0),
    rows_in_window   bigint NOT NULL CHECK (rows_in_window >= 0),
    rows_kept        bigint NOT NULL CHECK (rows_kept >= 0),
    rows_rejected    bigint NOT NULL CHECK (rows_rejected >= 0),
    finished_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (dataset_revision, subset, file_path)
);

-- Text contains U+FFFD (encoding damage in the source). Kept, not repaired.
ALTER TABLE stage.news_article
    ADD COLUMN has_encoding_damage boolean NOT NULL DEFAULT false;

-- One row per data-quality check per DWH load run.
CREATE TABLE etl.dq_check_result (
    run_id        bigint NOT NULL REFERENCES etl.run (run_id),
    check_name    text NOT NULL,
    severity      text NOT NULL CHECK (severity IN ('error', 'warning')),
    failing_rows  bigint NOT NULL CHECK (failing_rows >= 0),
    passed        boolean GENERATED ALWAYS AS (failing_rows = 0) STORED,
    description   text NOT NULL,
    checked_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, check_name)
);

-- Grain: one row per execution of the direction-prediction experiment.
-- Experiments are appended, never overwritten, so results stay reproducible.
CREATE TABLE dwh.ml_experiment (
    experiment_key  integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id          bigint NOT NULL REFERENCES etl.run (run_id),
    news_window     text NOT NULL,
    sentiment_model_key smallint NOT NULL REFERENCES dwh.dim_sentiment_model (model_key),
    target_rule     text NOT NULL,
    split_rule      text NOT NULL,
    feature_notes   text NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now()
);

-- Grain: one row per model configuration (algorithm x feature set).
CREATE TABLE dwh.dim_ml_model (
    ml_model_key  smallint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    model_name    text NOT NULL,
    feature_set   text NOT NULL,
    description   text NOT NULL,
    CONSTRAINT dim_ml_model_uq UNIQUE (model_name, feature_set)
);

-- Grain: one row per experiment x model x stock x feature session t.
-- Features use information available at the close of session t; the target is
-- the direction of the adjusted-close return from t to the next trading day.
CREATE TABLE dwh.fact_prediction (
    experiment_key    integer NOT NULL REFERENCES dwh.ml_experiment (experiment_key),
    ml_model_key      smallint NOT NULL REFERENCES dwh.dim_ml_model (ml_model_key),
    stock_key         smallint NOT NULL REFERENCES dwh.dim_stock (stock_key),
    date_key          integer NOT NULL REFERENCES dwh.dim_date (date_key),
    target_date_key   integer NOT NULL REFERENCES dwh.dim_date (date_key),
    fold              smallint NOT NULL CHECK (fold >= 1),
    prob_up           numeric(9, 8) NOT NULL CHECK (prob_up BETWEEN 0 AND 1),
    predicted_up      boolean NOT NULL,
    actual_up         boolean NOT NULL,
    actual_return_pct numeric(12, 6) NOT NULL,
    PRIMARY KEY (experiment_key, ml_model_key, stock_key, date_key),
    CONSTRAINT fact_prediction_target_after_features CHECK (target_date_key > date_key)
);

-- Grain: one row per experiment x model x evaluation fold x metric.
-- fold 0 means all test folds pooled.
CREATE TABLE dwh.fact_model_metric (
    experiment_key  integer NOT NULL REFERENCES dwh.ml_experiment (experiment_key),
    ml_model_key    smallint NOT NULL REFERENCES dwh.dim_ml_model (ml_model_key),
    fold            smallint NOT NULL CHECK (fold >= 0),
    test_start      date NOT NULL,
    test_end        date NOT NULL,
    metric_name     text NOT NULL CHECK (metric_name IN
                        ('accuracy', 'precision', 'recall', 'f1', 'roc_auc', 'n_test', 'share_up')),
    metric_value    numeric(12, 6),
    PRIMARY KEY (experiment_key, ml_model_key, fold, metric_name)
);

-- Power BI views. Read-only conveniences over the star schema; no logic that
-- the facts do not already hold except the joins and the article-weighted mean.

-- One row per stock x trading day with price and news summed over all sources
-- for each sentiment model. A day without news has news_count 0 and NULL
-- sentiment (not 0, which would read as "neutral").
CREATE VIEW dwh.v_stock_day AS
SELECT p.stock_key, p.date_key, m.model_key,
       p.adj_close_price, p.close_price, p.volume, p.daily_return_pct,
       coalesce(s.news_count, 0) AS news_count,
       coalesce(s.positive_count, 0) AS positive_count,
       coalesce(s.negative_count, 0) AS negative_count,
       coalesce(s.neutral_count, 0) AS neutral_count,
       s.sum_sentiment_score / nullif(s.news_count, 0) AS avg_sentiment_score
  FROM dwh.fact_stock_price p
 CROSS JOIN dwh.dim_sentiment_model m
  LEFT JOIN (SELECT stock_key, date_key, model_key,
                    sum(news_count) AS news_count, sum(positive_count) AS positive_count,
                    sum(negative_count) AS negative_count, sum(neutral_count) AS neutral_count,
                    sum(sum_sentiment_score) AS sum_sentiment_score
               FROM dwh.fact_daily_sentiment
              GROUP BY stock_key, date_key, model_key) s
         ON s.stock_key = p.stock_key AND s.date_key = p.date_key AND s.model_key = m.model_key;

-- Latest experiment only, for the prediction report page.
CREATE VIEW dwh.v_latest_prediction AS
SELECT f.*
  FROM dwh.fact_prediction f
 WHERE f.experiment_key = (SELECT max(experiment_key) FROM dwh.ml_experiment);

CREATE VIEW dwh.v_latest_model_metric AS
SELECT f.*
  FROM dwh.fact_model_metric f
 WHERE f.experiment_key = (SELECT max(experiment_key) FROM dwh.ml_experiment);

INSERT INTO etl.schema_migration (version) VALUES ('006_history_sentiment_ml');
COMMIT;
