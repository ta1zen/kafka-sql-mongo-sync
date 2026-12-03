import logging
import signal
import time

import psycopg
from confluent_kafka import KafkaException

from app.checkpoint import Checkpoint, CheckpointStore
from app.config import Settings
from app.publisher import BookPublisher, DeliveryError
from app.repository import BookRepository

log = logging.getLogger("producer")


class ProducerService:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._repository = BookRepository(settings.postgres_dsn)
        self._publisher = BookPublisher(settings.kafka_bootstrap_servers, settings.kafka_topic)
        self._checkpoints = CheckpointStore(settings.state_file)
        self._running = True

    def stop(self, *_: object) -> None:
        log.info("Shutdown requested")
        self._running = False

    def run(self) -> None:
        checkpoint = self._checkpoints.load()
        log.info(
            "Producer started: topic=%s, poll interval=%ss, checkpoint updated_at=%s id=%d",
            self._settings.kafka_topic,
            self._settings.poll_interval_seconds,
            checkpoint.updated_at.isoformat(),
            checkpoint.last_id,
        )
        try:
            while self._running:
                full_batch = False
                try:
                    checkpoint, full_batch = self._sync_once(checkpoint)
                except psycopg.Error as error:
                    log.error("SQL database error: %s", error)
                except (KafkaException, DeliveryError, BufferError) as error:
                    log.error("Kafka error, batch will be retried: %s", error)
                if not full_batch:
                    self._sleep(self._settings.poll_interval_seconds)
        finally:
            self._publisher.close()
            self._repository.close()
            log.info("Producer stopped")

    def _sync_once(self, checkpoint: Checkpoint) -> tuple[Checkpoint, bool]:
        books = self._repository.fetch_changed_since(checkpoint, self._settings.batch_size)
        if not books:
            return checkpoint, False
        for book in books:
            log.info(
                "Detected %s record id=%d title=%r updated_at=%s",
                "NEW" if book.is_new else "CHANGED",
                book.id,
                book.title,
                book.updated_at.isoformat(),
            )
            self._publisher.publish(book)
        self._publisher.flush()
        last = books[-1]
        checkpoint = Checkpoint(last.updated_at, last.id)
        self._checkpoints.save(checkpoint)
        log.info(
            "Published %d message(s), checkpoint moved to updated_at=%s id=%d",
            len(books),
            checkpoint.updated_at.isoformat(),
            checkpoint.last_id,
        )
        return checkpoint, len(books) == self._settings.batch_size

    def _sleep(self, seconds: float) -> None:
        deadline = time.monotonic() + seconds
        while self._running and time.monotonic() < deadline:
            time.sleep(0.2)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-5s %(name)s | %(message)s")
    service = ProducerService(Settings.from_env())
    signal.signal(signal.SIGTERM, service.stop)
    signal.signal(signal.SIGINT, service.stop)
    service.run()


if __name__ == "__main__":
    main()
