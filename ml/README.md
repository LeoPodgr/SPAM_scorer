# Фильтр SMS-спама

Сервис читает SMS из Kafka и возвращает вероятность спама. Оператор может использовать ее для фильтрации сообщений. При вероятности от 0,5 включительно модель ставит метку `spam`.

## Подключение к проекту

Добавьте сервис в общий `docker-compose.yml` рядом с папкой `ml`. Брокер и скорер должны находиться в одной сети. При первой сборке Docker скачает веса BGE-M3. Обученный CatBoost лежит в `ml/model/spam.cbm`.

```yaml
services:
  sms-scorer:
    build: ./ml
    environment:
      KAFKA_BOOTSTRAP_SERVERS: kafka:9092
      KAFKA_INPUT_TOPIC: sms.raw
      KAFKA_OUTPUT_TOPIC: sms.predictions
    restart: unless-stopped
```

Создайте топики `sms.raw` и `sms.predictions` при инициализации Kafka. Из корня командного проекта выполните `docker compose up -d --build`.

## Сообщения Kafka

Симулятор или UI отправляет в `sms.raw` текст сообщения, его идентификатор и время в UTC. Ключ в обоих топиках равен `message_id` в UTF-8.

```json
{"message_id":"sms-001","event_time":"2026-12-08T12:00:00Z","text":"Are we still meeting for lunch today?"}
```

В `sms.predictions` сервис возвращает исходные поля и добавляет `prediction` (`ham` или `spam`), `spam_probability` (число от 0 до 1), `model_version` и `scored_at` (время предсказания в UTC).

На Apple M2 Pro прогретый сервис обработал через Kafka 100 SMS за 11,2 с (8,94 SMS/с).

## Обучение

Данные взяты из SMS Spam Collection (Tiago Almeida и José María Gómez Hidalgo, CC BY 4.0). После удаления повторов 5 159 SMS разделены на обучение и тест в пропорции 80/20 с сохранением доли спама. [Датасет UCI](https://archive.ics.uci.edu/dataset/228/sms+spam+collection)

CatBoost получает эмбеддинг BGE-M3 из 1 024 чисел, длину SMS, число слов, цифр, заглавных букв, восклицательных знаков и ссылок. [BGE-M3](https://huggingface.co/BAAI/bge-m3)

На 1 032 тестовых SMS F1 по спаму составил 0,969. Модель распознала 123 из 128 спам-сообщений и ошибочно пометила как спам 3 обычных SMS. [Метрики](model/metrics.json)

Повторное обучение на CPU из корня проекта

```bash
docker compose run --rm --no-deps --user "$(id -u):$(id -g)" \
  -v "$PWD/ml/model:/app/model" sms-scorer python train.py
docker compose up -d --build sms-scorer
```
