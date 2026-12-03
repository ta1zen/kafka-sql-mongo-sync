import json
import logging

from confluent_kafka import KafkaError, Message, Producer

from app.models import Book

log = logging.getLogger("producer.kafka")


class DeliveryError(Exception):
    pass


class BookPublisher:
    def __init__(self, bootstrap_servers: str, topic: str) -> None:
        self._topic = topic
        self._failures: list[KafkaError] = []
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": "library-producer",
                "acks": "all",
                "enable.idempotence": True,
            }
        )

    def publish(self, book: Book) -> None:
        key = str(book.id)
        value = json.dumps(book.to_message(), ensure_ascii=False)
        log.info("Sending message key=%s value=%s", key, value)
        self._producer.produce(
            self._topic,
            key=key.encode("utf-8"),
            value=value.encode("utf-8"),
            on_delivery=self._on_delivery,
        )
        self._producer.poll(0)

    def flush(self, timeout: float = 15.0) -> None:
        undelivered = self._producer.flush(timeout)
        failures, self._failures = self._failures, []
        if undelivered or failures:
            raise DeliveryError(f"undelivered={undelivered}, failed={[str(error) for error in failures]}")

    def close(self) -> None:
        self._producer.flush(5)

    def _on_delivery(self, error: KafkaError | None, message: Message) -> None:
        if error is not None:
            self._failures.append(error)
            log.error("Delivery failed for key=%s: %s", message.key().decode("utf-8"), error)
            return
        log.info(
            "Delivered key=%s to topic=%s partition=%d offset=%d",
            message.key().decode("utf-8"),
            message.topic(),
            message.partition(),
            message.offset(),
        )
