import logging
import signal
import time

from confluent_kafka import Consumer, KafkaException, Message
from pymongo.errors import PyMongoError

from app.config import Settings
from app.models import Book, InvalidMessage
from app.repository import BookRepository

log = logging.getLogger("consumer")

MAX_RETRY_DELAY_SECONDS = 30


class ConsumerService:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._repository = BookRepository(settings.mongo_uri, settings.mongo_database, settings.mongo_collection)
        self._consumer = Consumer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "group.id": settings.kafka_group_id,
                "client.id": "library-consumer",
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
            }
        )
        self._running = True

    def stop(self, *_: object) -> None:
        log.info("Shutdown requested")
        self._running = False

    def run(self) -> None:
        self._consumer.subscribe([self._settings.kafka_topic], on_assign=self._on_assign)
        log.info("Consumer started: topic=%s, group=%s", self._settings.kafka_topic, self._settings.kafka_group_id)
        try:
            while self._running:
                message = self._consumer.poll(1.0)
                if message is None:
                    continue
                if message.error():
                    log.error("Kafka error: %s", message.error())
                    continue
                self._handle(message)
        finally:
            self._consumer.close()
            self._repository.close()
            log.info("Consumer stopped")

    def _handle(self, message: Message) -> None:
        key = message.key().decode("utf-8", errors="replace") if message.key() else None
        log.info(
            "Received key=%s from topic=%s partition=%d offset=%d value=%s",
            key,
            message.topic(),
            message.partition(),
            message.offset(),
            message.value().decode("utf-8", errors="replace") if message.value() else None,
        )
        try:
            book = Book.from_message(message.key(), message.value())
        except InvalidMessage as error:
            log.error("Skipping invalid message at offset %d: %s", message.offset(), error)
            self._commit(message)
            return
        if self._store(book):
            self._commit(message)

    def _store(self, book: Book) -> bool:
        delay = 1
        while self._running:
            try:
                result = self._repository.upsert(book)
                log.info(
                    "MongoDB upsert _id=%d result=%s documents_with_id=%d",
                    book.id,
                    result.value,
                    self._repository.count_by_id(book.id),
                )
                return True
            except PyMongoError as error:
                log.error("MongoDB unavailable, retry in %ds: %s", delay, error)
                time.sleep(delay)
                delay = min(delay * 2, MAX_RETRY_DELAY_SECONDS)
        return False

    def _commit(self, message: Message) -> None:
        try:
            self._consumer.commit(message=message, asynchronous=False)
        except KafkaException as error:
            log.warning("Offset commit failed, message may be redelivered: %s", error)

    def _on_assign(self, _: Consumer, partitions: list) -> None:
        log.info("Assigned partitions: %s", [partition.partition for partition in partitions])


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-5s %(name)s | %(message)s")
    service = ConsumerService(Settings.from_env())
    signal.signal(signal.SIGTERM, service.stop)
    signal.signal(signal.SIGINT, service.stop)
    service.run()


if __name__ == "__main__":
    main()
