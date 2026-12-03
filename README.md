# kafka-sql-mongo-sync

Система синхронізації даних між PostgreSQL та MongoDB через Apache Kafka на основі архітектури Producer–Consumer.

## Стек

- Python 3.12 (psycopg 3, confluent-kafka, pymongo)
- PostgreSQL 16 — джерело даних (таблиця `books`)
- Apache Kafka 4.3.1 у режимі KRaft — брокер повідомлень (топік `books`, 3 партиції)
- MongoDB 7 — цільове сховище (колекція `library.books`)
- Docker Compose

## Як працює

1. **Producer** періодично читає з PostgreSQL рядки, змінені після останнього чекпойнта `(updated_at, id)`, і публікує їх у Kafka з ключем `id` (`acks=all`, ідемпотентний продюсер). Чекпойнт зберігається у файлі лише після підтвердження доставки.
2. **Consumer** читає повідомлення з Kafka і робить upsert у MongoDB лише тоді, коли версія з повідомлення новіша за збережену (`updatedAt`). Офсет комітиться вручну після успішного запису.
3. Тригер `trg_books_updated_at` автоматично оновлює `updated_at` через `clock_timestamp()` при кожному `UPDATE`.

## Запуск

```bash
docker compose up -d --build
docker compose logs -f producer consumer
```

Зміна даних у PostgreSQL:

```bash
docker compose exec postgres psql -U library -d library -c "UPDATE books SET copies_available = copies_available + 1 WHERE id = 1;"
```

Перевірка в MongoDB:

```bash
docker compose exec mongo mongosh library --quiet --eval "db.books.find().sort({_id: 1})"
```

Зупинка:

```bash
docker compose down
```

## Структура

```
docker-compose.yml   сервіси postgres, kafka, kafka-init, mongo, producer, consumer
sql/init.sql         схема таблиці books, індекс, тригер, початкові дані
producer/app/        читання змін із PostgreSQL і публікація в Kafka
consumer/app/        читання з Kafka і запис у MongoDB
```
