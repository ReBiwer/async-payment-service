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
- **DLQ.** Очередь `payments.new` объявлена с `x-dead-letter-exchange: payments.dlx`; непрошедшие сообщения попадают в `payments.dlq` с заголовками `x-attempt` и `x-error`. Туда же уходит событие, по которому не удалось доставить webhook после трёх попыток.
- **Статусы.** `pending` → `succeeded` | `failed`. Переход выполняется одним `UPDATE ... WHERE id = :id AND status = 'pending' RETURNING *`, поэтому из нескольких консьюмеров, получивших дубль сообщения, строку обновит только один; остальные получат `None` и завершатся без побочных эффектов.
- **Webhook.** После успешной доставки выставляется `payments.webhook_delivered_at`; дубль сообщения по уже обработанному платежу не отправляет уведомление повторно.
- **Топология.** Очереди и связка DLX → DLQ объявляются до старта обработки (`connect → declare_topology → start`), `prefetch_count` задаётся каналом брокера (`RABBITMQ_PREFETCH_COUNT`, по умолчанию 10) — консьюмер обрабатывает несколько платежей параллельно.

## Эксплуатация

| Эндпоинт | Назначение |
|---|---|
| `GET /health` | liveness, без проверки зависимостей |
| `GET /ready` | готовность: `SELECT 1` в Postgres + подключение к RabbitMQ, `503` если что-то недоступно |
| `GET /metrics` | метрики Prometheus: `http_requests_total{method,path,status}`, `payments_created_total` |

- **Логи** — JSON в stdout: `ts`, `level`, `logger`, `message`, `request_id`, поля запроса (`method`, `path`, `status`, `duration_ms`), `exc_info` при ошибке.
- **X-Request-ID** — принимается из заголовка или генерируется, возвращается в ответе и попадает во все записи лога запроса.
- **Healthcheck** контейнера `api` в compose ходит на `/health`.

## Структура

```
src/
  api/            depends.py (X-API-Key, RepositoryDep), rest.py, health.py (/health, /ready)
  broker/         rabbit.py (брокер, канал с prefetch, очереди, DLX/DLQ, start_broker)
  db/             engine, фабрика сессий
  models/         Payment, Outbox
  repositories/   PaymentsRepository, OutboxRepository
  schemas/        Pydantic-модели запроса и ответа
  worker/         outbox_relay.py, consumer.py, webhook.py
  context.py      request_id в contextvar
  metrics.py      счётчики Prometheus
  log_config.py   JSON-форматтер и dictConfig для всех процессов
  main.py         точка входа FastAPI, middleware, /metrics
migrations/       Alembic
.github/workflows/ci.yml   линт, типы, тесты
```

## Проверка

```bash
uv run ruff check src tests
uv run ruff format --check src tests
uv run mypy src
docker compose exec -T postgres psql -U "$POSTGRES_USER" -d payments -c "select status, count(*) from payments group by status;"
docker compose exec -T rabbitmq rabbitmqctl list_queues name messages
```

Проверить DLQ: отправить в `payments.new` сообщение с несуществующим `payment_id` — после трёх попыток оно окажется в `payments.dlq`.

## Тесты

```bash
uv run pytest                    # все уровни, ~12 с
uv run pytest tests/unit
uv run pytest tests/integration
uv run pytest tests/e2e
uv run pytest -m "not live_rabbit"   # без живого RabbitMQ
```

Интеграционным и e2e нужен работающий Postgres из compose: тестовая база `payments_test` создаётся и мигрируется автоматически, dev-данные не затрагиваются.

| Уровень | Что проверяет |
|---|---|
| `tests/unit` | ретраи webhook (500 → повтор, 400 → отказ без повтора, таймауты, исчерпание попыток), выбор статуса 90/10, ветки ретрая и DLQ в консьюмере, перевод события в DLQ при недоставленном webhook, сравнение тела запроса с сохранённым платежом |
| `tests/integration` | коды API (401/422/202/409/404), повтор с тем же ключом, 10 параллельных запросов с одним ключом, запись payment + outbox одной транзакцией, конкурентный `complete()` (один победитель), `mark_webhook_delivered`, публикация релея и рост `attempts` при недоступном брокере, `/health`, `/ready` (включая 503), `/metrics`, `X-Request-ID` |
| `tests/e2e` | полный путь API → outbox → релей → обработка → webhook на реальном сокете: успех, `failed`, платёж без webhook, повторная доставка без второго уведомления, ретраи 500/503, отказ 404 без ретрая, увод события в DLQ при недоступном webhook |
| `tests/integration/test_rabbit_live.py` | живой RabbitMQ: объявление топологии, привязка `payments.dlx → payments.dlq`, попадание сообщения в DLQ после `reject`; помечены `live_rabbit` и пропускаются, если брокер недоступен |

RabbitMQ в остальных тестах подменяется фейковым брокером, поэтому прогон не конфликтует с запущенным `docker compose` и не засоряет реальные очереди. Порядок тестов и данные изолированы: таблицы `payments` и `outbox` очищаются перед каждым тестом.