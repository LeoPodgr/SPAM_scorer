CREATE TABLE IF NOT EXISTS public.sms_metrics_minute (
    minute      TIMESTAMPTZ PRIMARY KEY,
    total_count BIGINT NOT NULL,
    spam_count  BIGINT NOT NULL,
    ham_count   BIGINT NOT NULL,
    spam_share  DOUBLE PRECISION NOT NULL
);

DELETE FROM public.sms_metrics_minute;

INSERT INTO public.sms_metrics_minute (minute, total_count, spam_count, ham_count, spam_share)
SELECT
    date_trunc('minute', event_time, 'UTC') AS minute,
    COUNT(*) AS total_count,
    COUNT(*) FILTER (WHERE prediction = 'spam') AS spam_count,
    COUNT(*) FILTER (WHERE prediction = 'ham') AS ham_count,
    (COUNT(*) FILTER (WHERE prediction = 'spam'))::DOUBLE PRECISION / COUNT(*) AS spam_share
FROM public.sms_predictions
GROUP BY 1;
