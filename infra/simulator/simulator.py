import json
import os
import signal
import time
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import Producer
from loguru import logger

RUNNING = True

# Synthetic examples for a demo. No real subscriber data is used.
SAMPLE_SMS = [
    "Hey, are we still meeting for lunch today?",
    "Please call me when you arrive at the station.",
    "I'm running 10 minutes late, see you soon.",
    "Can you send me the notes from today's meeting?",
    "Your package will be delivered tomorrow between 9 and 11.",
    "Congratulations! You have won a free prize. Call now to claim your reward!",
    "URGENT! You have been selected for a cash bonus. Text WIN to 80085 now!",
    "Free entry in our weekly competition. Reply YES to claim your prize.",
    "Claim your exclusive offer now at www.example.com before it expires!",
    "You have been pre-approved for a loan. Apply today for instant cash.",
]


def stop_handler(*_):
    global RUNNING
    RUNNING = False


def main():
    signal.signal(signal.SIGTERM, stop_handler)
    signal.signal(signal.SIGINT, stop_handler)

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC", "sms.raw")
    interval = float(os.getenv("SEND_INTERVAL_SECONDS", "2"))
    if interval < 0.1:
        raise ValueError("SEND_INTERVAL_SECONDS must be at least 0.1")

    producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "broker.address.family": "v4",
            "enable.idempotence": True,
            "acks": "all",
            "message.timeout.ms": 30000,
        }
    )

    index = 0
    logger.info("SMS simulator started: topic={}, interval={}s", topic, interval)
    try:
        while RUNNING:
            message_id = f"sms-{uuid4().hex}"
            payload = {
                "message_id": message_id,
                "event_time": datetime.now(timezone.utc).isoformat(),
                "text": SAMPLE_SMS[index % len(SAMPLE_SMS)],
            }
            producer.produce(
                topic=topic,
                key=message_id.encode("utf-8"),
                value=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            )
            remaining = producer.flush(10)
            if remaining:
                raise RuntimeError(f"{remaining} Kafka message(s) were not delivered")

            logger.info("Published {}: {}", message_id, payload["text"])
            index += 1
            # Sleep in short increments so Ctrl+C / container stop is responsive.
            sleep_until = time.monotonic() + interval
            while RUNNING and time.monotonic() < sleep_until:
                time.sleep(min(0.2, sleep_until - time.monotonic()))
    finally:
        producer.flush(10)
        logger.info("SMS simulator stopped")


if __name__ == "__main__":
    main()
