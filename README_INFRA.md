# Инфраструктурная часть SMS Spam Filter

Этот пакет добавляется в корень общего репозитория. Папка `ml/` должна лежать рядом с `docker-compose.yml` и содержать ML-часть команды из предоставленного архива.

## Сервисы

- `kafka` — Kafka в KRaft-режиме для локальной демонстрации.
- `kafka-init` — автоматически создаёт `sms.raw` и `sms.predictions`.
- `postgres` — хранит исходный текст SMS и результаты инференса в `sms_predictions`.
- `sms-scorer` — ML-сервис команды, читает `sms.raw`, публикует в `sms.predictions`.
- `simulator` — отправляет синтетические SMS в `sms.raw`.
- `db-writer` — читает `sms.predictions` и идемпотентно сохраняет события в PostgreSQL.

## Запуск

Из корня репозитория:

```bash
cp .env.example .env
docker compose up --build
```

Первый запуск ML-контейнера может занять больше времени: Dockerfile из папки `ml/` скачивает модель BGE-M3 при сборке.

Kafka доступна другим контейнерам по `kafka:9092`, а с хост-машины — по `localhost:29092`. PostgreSQL доступен с хоста по `localhost:5432`.

## Контракт Kafka

Входной топик `sms.raw`:

```json
{"message_id":"sms-001","event_time":"2026-12-09T10:00:00+00:00","text":"Hello!"}
```

Kafka key должен быть UTF-8-байтами того же `message_id`. `event_time` — дата-время в UTC.

Выходной топик `sms.predictions` содержит исходные поля и поля `prediction` (`spam`/`ham`), `spam_probability` (0..1), `model_version`, `scored_at` (UTC).

## Проверка

```bash
# Состояние контейнеров
docker compose ps

# Логи конкретных компонентов
docker compose logs -f simulator
docker compose logs -f sms-scorer
docker compose logs -f db-writer

# Проверить сохранённые события
docker compose exec postgres psql -U sms_user -d sms_db \
  -c "SELECT message_id, prediction, spam_probability, model_version, scored_at FROM sms_predictions ORDER BY ingested_at DESC LIMIT 10;"

# Количество событий по классам
docker compose exec postgres psql -U sms_user -d sms_db \
  -c "SELECT prediction, COUNT(*) FROM sms_predictions GROUP BY prediction;"
```

Чтобы полностью пересоздать БД с нуля (это удалит сохранённые данные):

```bash
docker compose down -v
docker compose up --build
```

## Интеграция с Airflow и UI

Airflow и Streamlit подключаются к сервису `postgres` по адресу `postgres:5432`, используя базу `sms_db` и таблицу `sms_predictions`. Для подключения из другого контейнера hostname `localhost` использовать нельзя.

Таблица содержит `event_time`, `prediction`, `spam_probability`, `model_version`, `scored_at` и `ingested_at`. На её основе можно строить почасовые/дневные витрины и графики количества spam/ham и среднего spam score.
