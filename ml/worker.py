import json
import os
import signal
from datetime import datetime, timedelta, timezone

from loguru import logger

from kafka_io import consumer, producer, publish
from scorer import Scorer


def parse_sms(message):
    data = json.loads(message.value())
    message_id, event_time, text = data["message_id"], data["event_time"], data["text"]
    if not isinstance(message_id, str) or not message_id.strip():
        raise ValueError("message_id must be a non-empty string")
    if message.key() != message_id.encode("utf-8"):
        raise ValueError("Kafka key must match message_id")
    if not isinstance(text, str) or not text.strip():
        raise ValueError("text must be a non-empty string")
    if datetime.fromisoformat(event_time).utcoffset() != timedelta(0):
        raise ValueError("event_time must be in UTC")
    return {"message_id": message_id, "event_time": event_time, "text": text}


class ProcessingService:
    def __init__(self):
        self.scorer = Scorer()
        self.input = consumer("sms-scorer", os.getenv("KAFKA_INPUT_TOPIC", "sms.raw"))
        self.output = producer()
        self.output_topic = os.getenv("KAFKA_OUTPUT_TOPIC", "sms.predictions")
        self.running = True

    def stop(self, *_):
        self.running = False

    def process_messages(self):
        try:
            logger.info("SMS scorer ready")
            while self.running:
                message = self.input.poll(1)
                if message is None:
                    continue
                if message.error():
                    raise RuntimeError(message.error())
                try:
                    sms = parse_sms(message)
                except (ValueError, KeyError, TypeError) as error:
                    logger.warning(
                        "Invalid SMS in partition {} at offset {}: {}",
                        message.partition(),
                        message.offset(),
                        error,
                    )
                else:
                    result = self.scorer.predict(sms["text"])
                    score = {
                        **sms,
                        **result,
                        "scored_at": datetime.now(timezone.utc).isoformat(),
                    }
                    publish(self.output, self.output_topic, score, sms["message_id"])
                self.input.commit(message=message, asynchronous=False)
        finally:
            self.input.close()
            self.output.flush(5)


if __name__ == "__main__":
    service = ProcessingService()
    signal.signal(signal.SIGTERM, service.stop)
    signal.signal(signal.SIGINT, service.stop)
    service.process_messages()
