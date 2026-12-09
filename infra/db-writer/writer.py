import json
import math
import os
import signal
from datetime import datetime, timedelta

import psycopg
from confluent_kafka import Consumer
from loguru import logger

RUNNING = True


def stop_handler(*_):
    global RUNNING
    RUNNING = False


def parse_prediction(raw_value: bytes) -> dict:
    payload = json.loads(raw_value.decode("utf-8"))

    required = (
        "message_id",
        "event_time",
        "text",
        "prediction",
        "spam_probability",
        "model_version",
        "scored_at",
    )
    missing = [field for field in required if field not in payload]
    if missing:
        raise ValueError(f"Missing fields: {', '.join(missing)}")

    message_id = payload["message_id"]
    text = payload["text"]
    prediction = payload["prediction"]
    model_version = payload["model_version"]

    if not isinstance(message_id, str) or not message_id.strip():
        raise ValueError("message_id must be a non-empty string")
    if not isinstance(text, str) or not text.strip():
        raise ValueError("text must be a non-empty string")
    if prediction not in ("spam", "ham"):
        raise ValueError("prediction must be 'spam' or 'ham'")
    if not isinstance(model_version, str) or not model_version.strip():
        raise ValueError("model_version must be a non-empty string")

    probability = float(payload["spam_probability"])
    if not math.isfinite(probability) or not 0.0 <= probability <= 1.0:
        raise ValueError("spam_probability must be a finite number between 0 and 1")

    event_time = datetime.fromisoformat(payload["event_time"].replace("Z", "+00:00"))
    scored_at = datetime.fromisoformat(payload["scored_at"].replace("Z", "+00:00"))
    for field_name, value in (("event_time", event_time), ("scored_at", scored_at)):
        if value.utcoffset() != timedelta(0):
            raise ValueError(f"{field_name} must be in UTC")

    return {
        "message_id": message_id,
        "event_time": event_time,
        "text": text,
        "prediction": prediction,
        "spam_probability": probability,
        "model_version": model_version,
        "scored_at": scored_at,
    }


def save_prediction(connection, item: dict) -> None:
    sql = """
        INSERT INTO sms_predictions (
            message_id, event_time, text, prediction,
            spam_probability, model_version, scored_at, ingested_at
        )
        VALUES (
            %(message_id)s, %(event_time)s, %(text)s, %(prediction)s,
            %(spam_probability)s, %(model_version)s, %(scored_at)s, NOW()
        )
        ON CONFLICT (message_id) DO UPDATE SET
            event_time = EXCLUDED.event_time,
            text = EXCLUDED.text,
            prediction = EXCLUDED.prediction,
            spam_probability = EXCLUDED.spam_probability,
            model_version = EXCLUDED.model_version,
            scored_at = EXCLUDED.scored_at,
            ingested_at = NOW()
    """
    with connection.cursor() as cursor:
        cursor.execute(sql, item)
    connection.commit()


def main():
    signal.signal(signal.SIGTERM, stop_handler)
    signal.signal(signal.SIGINT, stop_handler)

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.getenv("KAFKA_INPUT_TOPIC", "sms.predictions")
    dsn = os.getenv(
        "POSTGRES_DSN",
        "postgresql://sms_user:sms_password@postgres:5432/sms_db",
    )

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "broker.address.family": "v4",
            "group.id": "sms-postgres-writer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        }
    )
    consumer.subscribe([topic])

    logger.info("DB writer started: topic={}, group=sms-postgres-writer", topic)
    try:
        with psycopg.connect(dsn) as connection:
            while RUNNING:
                message = consumer.poll(1.0)
                if message is None:
                    continue
                if message.error():
                    raise RuntimeError(message.error())

                try:
                    item = parse_prediction(message.value())
                    save_prediction(connection, item)
                    logger.info(
                        "Saved prediction message_id={} prediction={} probability={:.4f}",
                        item["message_id"],
                        item["prediction"],
                        item["spam_probability"],
                    )
                except (ValueError, TypeError, KeyError, AttributeError, json.JSONDecodeError) as error:
                    # A malformed event is logged and skipped so it cannot block the partition forever.
                    logger.exception("Invalid prediction at offset {}: {}", message.offset(), error)
                # Commit only after the DB transaction succeeds (or after intentionally skipping bad data).
                consumer.commit(message=message, asynchronous=False)
    finally:
        consumer.close()
        logger.info("DB writer stopped")


if __name__ == "__main__":
    main()
