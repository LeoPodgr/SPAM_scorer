CREATE TABLE IF NOT EXISTS sms_predictions (
    message_id       TEXT PRIMARY KEY,
    event_time       TIMESTAMPTZ NOT NULL,
    text             TEXT NOT NULL,
    prediction       TEXT NOT NULL CHECK (prediction IN ('spam', 'ham')),
    spam_probability DOUBLE PRECISION NOT NULL CHECK (spam_probability >= 0 AND spam_probability <= 1),
    model_version    TEXT NOT NULL,
    scored_at        TIMESTAMPTZ NOT NULL,
    ingested_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_sms_predictions_event_time
    ON sms_predictions (event_time DESC);

CREATE INDEX IF NOT EXISTS idx_sms_predictions_prediction
    ON sms_predictions (prediction);

CREATE INDEX IF NOT EXISTS idx_sms_predictions_scored_at
    ON sms_predictions (scored_at DESC);
