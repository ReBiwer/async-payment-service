# Асинхронный сервис процессинга платежей

Принимает запросы на оплату, обрабатывает их через эмуляцию платёжного шлюза и уведомляет клиента webhook-ом. Стек: FastAPI, Pydantic v2, SQLAlchemy 2.0 (async), PostgreSQL, RabbitMQ (FastStream), Alembic, Docker.

## Запуск

```bash
cp .env.example .env   # заполнить API_KEY
docker compose up --build
```

Поднимаются: `postgres`, `rabbitmq`, `migrate` (одноразовый, `alembic upgrade head`), `api` (порт 8000), `outbox_relay`, `consumer`.
Swagger — http://localhost:8000/docs, RabbitMQ UI — http://localhost:15672.

Локально без Docker:

```bash
uv sync
uv run alembic upgrade head
uv run uvicorn src.main:app --reload
uv run python -m src.worker.outbox_relay
uv run python -m src.worker.consumer
```

## Переменные окружения

| Переменная | Назначение |
|---|---|
| `API_KEY` | статический ключ для заголовка `X-API-Key` |
| `WEBHOOK_TIMEOUT` | таймаут запроса webhook, секунды |
| `POSTGRES_*` | хост, порт, пользователь, пароль, база |
| `RABBITMQ_*` | хост, порт, пользователь, пароль |
| `OUTBOX_BATCH_SIZE`, `OUTBOX_POLL_INTERVAL` | размер пачки и пауза релея outbox |

## API

### Создание платежа

```bash
curl -X POST http://localhost:8000/api/v1/payments \
  -H "Content-Type: application/json" \
  -H "X-API-Key: $API_KEY" \
  -H "Idempotency-Key: 7f1c1f7e-1b7a-4d3f-9f71-2f6f5c1a1234" \
  -d '{
        "amount": "1500.50",
        "currency": "RUB",
        "description": "Оплата доступа",
        "metadata": {"order_id": "A-42"},
        "webhook_url": "https://example.com/webhook"
      }'
```

Ответ `202 Accepted`:

```json
{
  "payment_id": "9f950d53-de49-4694-9b66-6336463d2757",
  "status": "pending",
  "created_at": "2026-12-08T12:48:27.605610Z"
}
```

Повторный запрос с тем же `Idempotency-Key` и тем же телом вернёт тот же `payment_id` и не создаст вторую запись. Если тело отличается — `409 Conflict`.

### Получение платежа

```bash
curl http://localhost:8000/api/v1/payments/9f950d53-de49-4694-9b66-6336463d2757 \
  -H "X-API-Key: $API_KEY"
```

```json
{
  "id": "9f950d53-de49-4694-9b66-6336463d2757",
  "amount": "1500.50",
  "currency": "RUB",
  "description": "Оплата доступа",
  "metadata": {"order_id": "A-42"},
  "status": "succeeded",
  "webhook_url": "https://example.com/webhook",
  "created_at": "2026-12-08T12:48:27.605610Z",
  "processed_at": "2026-12-08T12:48:31.104220Z"
}
```

Коды: `401` без ключа, `202` создание, `409` конфликт идемпотентности, `404` неизвестный платёж, `422` невалидные данные.

## Как устроено

```
POST /api/v1/payments
        │  payment + outbox (одна транзакция)
        ▼
   outbox_relay ──► RabbitMQ payments.new ──► consumer
                        │                        │ эмуляция 2–5 с, 90 % успех
                        │                        ▼
                        │                   UPDATE payments (succeeded/failed)
                        │                        │
                        │                        ▼
                        │                   webhook клиенту (3 попытки)
                        ▼
                payments.dlx ──► payments.dlq (после 3 неудачных обработок)
```

- **Outbox.** Событие `payment.created` пишется в таблицу `outbox` в той же транзакции, что и платёж, поэтому событие не может потеряться или появиться без платежа. Релей забирает пачку через `SELECT ... FOR UPDATE SKIP LOCKED`, публикует в брокер и помечает строки `published`.
- **Идемпотентность.** Уникальный индекс на `payments.idempotency_key` — окончательная гарантия; предварительный `SELECT` это только быстрый путь. Параллельный дубль ловится по `IntegrityError` и возвращает существующий платёж.
- **Ретраи.** Публикация в брокер повторяется при следующем тике релея (`attempts` в outbox). Обработка сообщения повторяется трижды с задержкой `2^n` секунд, после чего сообщение уходит в DLQ. Webhook отправляется до трёх раз с экспоненциальной задержкой и джиттером; ответы `4xx` (кроме `408`, `429`) не ретраятся.
- **DLQ.** Очередь `payments.new` объявлена с `x-dead-letter-exchange: payments.dlx`; непрошедшие сообщения попадают в `payments.dlq` с заголовками `x-attempt` и `x-error`.
- **Статусы.** `pending` → `succeeded` | `failed`. Переход выполняет только консьюмер, и только из `pending`, поэтому повторная доставка не меняет уже обработанный платёж.

## Структура

```
src/
  api/            depends.py (X-API-Key, RepositoryDep), rest.py (эндпоинты)
  broker/         rabbit.py (брокер, очереди, DLX/DLQ)
  db/             engine, фабрика сессий
  models/         Payment, Outbox
  repositories/   PaymentsRepository, OutboxRepository
  schemas/        Pydantic-модели запроса и ответа
  worker/         outbox_relay.py, consumer.py, webhook.py
  log_config.py   dictConfig для всех процессов
  main.py         точка входа FastAPI
migrations/       Alembic
```

## Проверка

```bash
uv run ruff check src
uv run ruff format --check src
docker compose exec -T postgres psql -U "$POSTGRES_USER" -d payments -c "select status, count(*) from payments group by status;"
docker compose exec -T rabbitmq rabbitmqctl list_queues name messages
```

Проверить DLQ: отправить в `payments.new` сообщение с несуществующим `payment_id` — после трёх попыток оно окажется в `payments.dlq`.

## Тесты

```bash
uv run pytest                    # все уровни, ~10 с
uv run pytest tests/unit
uv run pytest tests/integration
uv run pytest tests/e2e
```

Интеграционным и e2e нужен только работающий Postgres из compose: тестовая база `payments_test` создаётся и мигрируется автоматически, dev-данные не затрагиваются.

| Уровень | Что проверяет |
|---|---|
| `tests/unit` | ретраи webhook (500 → повтор, 400 → отказ без повтора, таймауты, исчерпание попыток), выбор статуса 90/10, ветки ретрая и DLQ в консьюмере, сравнение тела запроса с сохранённым платежом |
| `tests/integration` | коды API (401/422/202/409/404), повтор с тем же ключом, 10 параллельных запросов с одним ключом, запись payment + outbox одной транзакцией, переходы `pending → succeeded/failed`, публикация релея и рост `attempts` при недоступном брокере |
| `tests/e2e` | полный путь API → outbox → релей → обработка → webhook на реальном сокете: успех, `failed`, платёж без webhook, повторная доставка без второго уведомления, ретраи 500/503, отказ 404 без ретрая |

RabbitMQ в тестах подменяется фейковым брокером, поэтому прогон не конфликтует с запущенным `docker compose` и не засоряет реальные очереди. Порядок тестов и данные изолированы: таблицы `payments` и `outbox` очищаются перед каждым тестом.