from dataclasses import dataclass
from datetime import datetime, timezone


def to_iso(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


@dataclass(frozen=True)
class Book:
    id: int
    title: str
    author: str
    published_year: int
    copies_available: int
    created_at: datetime
    updated_at: datetime

    @property
    def is_new(self) -> bool:
        return self.created_at == self.updated_at

    def to_message(self) -> dict:
        return {
            "id": self.id,
            "title": self.title,
            "author": self.author,
            "publishedYear": self.published_year,
            "copiesAvailable": self.copies_available,
            "createdAt": to_iso(self.created_at),
            "updatedAt": to_iso(self.updated_at),
        }
