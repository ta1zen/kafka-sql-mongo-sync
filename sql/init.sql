CREATE TABLE IF NOT EXISTS books (
    id               SERIAL PRIMARY KEY,
    title            VARCHAR(255) NOT NULL,
    author           VARCHAR(255) NOT NULL,
    published_year   INT          NOT NULL,
    copies_available INT          NOT NULL DEFAULT 0 CHECK (copies_available >= 0),
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS ix_books_updated_at_id ON books (updated_at, id);

CREATE OR REPLACE FUNCTION set_updated_at() RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at := clock_timestamp();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_books_updated_at ON books;
CREATE TRIGGER trg_books_updated_at
    BEFORE UPDATE ON books
    FOR EACH ROW
    EXECUTE FUNCTION set_updated_at();

INSERT INTO books (title, author, published_year, copies_available) VALUES
    ('Кобзар', 'Тарас Шевченко', 1840, 5),
    ('Тигролови', 'Іван Багряний', 1944, 3),
    ('Лісова пісня', 'Леся Українка', 1911, 4),
    ('Intermezzo', 'Михайло Коцюбинський', 1908, 2),
    ('Designing Data-Intensive Applications', 'Martin Kleppmann', 2017, 1);
