import psycopg
from psycopg.rows import class_row

from app.checkpoint import Checkpoint
from app.models import Book

CHANGED_BOOKS_QUERY = """
    SELECT id, title, author, published_year, copies_available, created_at, updated_at
    FROM books
    WHERE (updated_at, id) > (%s, %s)
    ORDER BY updated_at, id
    LIMIT %s
"""


class BookRepository:
    def __init__(self, dsn: str) -> None:
        self._dsn = dsn
        self._connection: psycopg.Connection | None = None

    def _connect(self) -> psycopg.Connection:
        if self._connection is None or self._connection.closed:
            self._connection = psycopg.connect(self._dsn, autocommit=True, connect_timeout=5)
        return self._connection

    def fetch_changed_since(self, checkpoint: Checkpoint, limit: int) -> list[Book]:
        try:
            with self._connect().cursor(row_factory=class_row(Book)) as cursor:
                cursor.execute(CHANGED_BOOKS_QUERY, (checkpoint.updated_at, checkpoint.last_id, limit))
                return cursor.fetchall()
        except psycopg.OperationalError:
            self.close()
            raise

    def close(self) -> None:
        if self._connection is not None and not self._connection.closed:
            self._connection.close()
        self._connection = None
