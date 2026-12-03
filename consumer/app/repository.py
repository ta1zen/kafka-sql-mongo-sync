from enum import Enum

from pymongo import MongoClient
from pymongo.errors import DuplicateKeyError

from app.models import Book


class UpsertResult(Enum):
    INSERTED = "INSERTED"
    UPDATED = "UPDATED"
    UNCHANGED = "UNCHANGED"
    STALE = "STALE"


class BookRepository:
    def __init__(self, uri: str, database: str, collection: str) -> None:
        self._client = MongoClient(uri, serverSelectionTimeoutMS=5000, tz_aware=True)
        self._collection = self._client[database][collection]

    def upsert(self, book: Book) -> UpsertResult:
        document = book.to_document()
        book_id = document.pop("_id")
        try:
            result = self._collection.update_one(
                {"_id": book_id, "updatedAt": {"$lte": book.updated_at}},
                {"$set": document},
                upsert=True,
            )
        except DuplicateKeyError:
            return UpsertResult.STALE
        if result.upserted_id is not None:
            return UpsertResult.INSERTED
        if result.modified_count:
            return UpsertResult.UPDATED
        return UpsertResult.UNCHANGED

    def count_by_id(self, book_id: int) -> int:
        return self._collection.count_documents({"_id": book_id})

    def close(self) -> None:
        self._client.close()
