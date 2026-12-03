import json
from dataclasses import dataclass
from datetime import datetime

REQUIRED_FIELDS = ("id", "title", "author", "publishedYear", "copiesAvailable", "createdAt", "updatedAt")


class InvalidMessage(ValueError):
    pass


@dataclass(frozen=True)
class Book:
    id: int
    title: str
    author: str
    published_year: int
    copies_available: int
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_message(cls, key: bytes | None, value: bytes | None) -> "Book":
        if value is None:
            raise InvalidMessage("empty message value")
        try:
            payload = json.loads(value.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise InvalidMessage(f"value is not valid JSON: {error}") from error
        if not isinstance(payload, dict):
            raise InvalidMessage("value is not a JSON object")
        missing = [field for field in REQUIRED_FIELDS if field not in payload]
        if missing:
            raise InvalidMessage(f"missing fields: {', '.join(missing)}")
        try:
            book = cls(
                id=int(payload["id"]),
                title=str(payload["title"]),
                author=str(payload["author"]),
                published_year=int(payload["publishedYear"]),
                copies_available=int(payload["copiesAvailable"]),
                created_at=datetime.fromisoformat(payload["createdAt"]),
                updated_at=datetime.fromisoformat(payload["updatedAt"]),
            )
        except (TypeError, ValueError) as error:
            raise InvalidMessage(f"invalid field value: {error}") from error
        if key is not None and key.decode("utf-8", errors="replace") != str(book.id):
            raise InvalidMessage(f"message key {key!r} does not match id {book.id}")
        return book

    def to_document(self) -> dict:
        return {
            "_id": self.id,
            "title": self.title,
            "author": self.author,
            "publishedYear": self.published_year,
            "copiesAvailable": self.copies_available,
            "createdAt": self.created_at,
            "updatedAt": self.updated_at,
        }
