import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    postgres_dsn: str
    kafka_bootstrap_servers: str
    kafka_topic: str
    poll_interval_seconds: float
    batch_size: int
    state_file: str

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            postgres_dsn=os.getenv("POSTGRES_DSN", "postgresql://library:library@localhost:5432/library"),
            kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            kafka_topic=os.getenv("KAFKA_TOPIC", "books"),
            poll_interval_seconds=float(os.getenv("POLL_INTERVAL_SECONDS", "5")),
            batch_size=int(os.getenv("BATCH_SIZE", "100")),
            state_file=os.getenv("STATE_FILE", "producer_state.json"),
        )
