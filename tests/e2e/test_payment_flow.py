"""E2E: создание платежа → outbox → публикация → обработка → webhook."""

import uuid
from types import SimpleNamespace
from typing import cast

import pytest
from faststream.rabbit import RabbitMessage
from sqlalchemy import select

from src.models.outbox import Outbox, OutboxStatus
from src.models.payment import Payment, PaymentStatus
from src.worker import consumer, outbox_relay, webhook
from src.worker.webhook import WebhookDeliveryError


@pytest.fixture
def relayed(monkeypatch) -> list[dict]:
    """Подменяет брокер: запоминает опубликованные события вместо отправки в RabbitMQ."""
    messages: list[dict] = []

    async def publish(message, queue=None, persist=False, headers=None):
        messages.append(message)

    monkeypatch.setattr(outbox_relay, "broker", SimpleNamespace(publish=publish))
    return messages


@pytest.fixture(autouse=True)
def fast_sleep(monkeypatch) -> None:
    """Убирает реальные задержки эмуляции и ретраев, чтобы тесты шли быстро."""

    async def no_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr(consumer, "asyncio", SimpleNamespace(sleep=no_sleep))
    monkeypatch.setattr(webhook, "asyncio", SimpleNamespace(sleep=no_sleep))


async def create_payment(client, api_key: str, webhook_url: str | None) -> dict:
    response = await client.post(
        "/api/v1/payments",
        json={
            "amount": "1500.50",
            "currency": "RUB",
            "description": "e2e",
            "metadata": {"order_id": "A-42"},
            "webhook_url": webhook_url,
        },
        headers={"X-API-Key": api_key, "Idempotency-Key": str(uuid.uuid4())},
    )
    assert response.status_code == 202
    return response.json()


async def stored_payment(session_factory, payment_id: str) -> Payment:
    async with session_factory() as session:
        payment = await session.get(Payment, uuid.UUID(payment_id))
    assert payment is not None
    return payment


async def test_successful_payment_full_flow(
    client, api_key, session_factory, webhook, relayed, monkeypatch
) -> None:
    monkeypatch.setattr(consumer.random, "random", lambda: 0.1)

    created = await create_payment(client, api_key, webhook.url("/hook"))
    payment_id = created["payment_id"]

    assert await outbox_relay.publish_pending() == 1
    await consumer.process(relayed[0])

    payment = await stored_payment(session_factory, payment_id)
    assert payment.status is PaymentStatus.SUCCEEDED
    assert payment.processed_at is not None

    assert len(webhook.requests) == 1
    delivered = webhook.requests[0]
    assert delivered["payment_id"] == payment_id
    assert delivered["status"] == "succeeded"
    assert delivered["amount"] == "1500.50"
    assert delivered["currency"] == "RUB"

    async with session_factory() as session:
        event = await session.scalar(select(Outbox))
    assert event is not None
    assert event.status is OutboxStatus.PUBLISHED


async def test_failed_payment_flow(
    client, api_key, session_factory, webhook, relayed, monkeypatch
) -> None:
    monkeypatch.setattr(consumer.random, "random", lambda: 0.99)

    created = await create_payment(client, api_key, webhook.url("/hook"))
    payment_id = created["payment_id"]

    await outbox_relay.publish_pending()
    await consumer.process(relayed[0])

    payment = await stored_payment(session_factory, payment_id)
    assert payment.status is PaymentStatus.FAILED

    assert [request["status"] for request in webhook.requests] == ["failed"]


async def test_payment_without_webhook_is_still_processed(
    client, api_key, session_factory, relayed, monkeypatch
) -> None:
    monkeypatch.setattr(consumer.random, "random", lambda: 0.1)

    created = await create_payment(client, api_key, None)

    await outbox_relay.publish_pending()
    await consumer.process(relayed[0])

    payment = await stored_payment(session_factory, created["payment_id"])
    assert payment.status is PaymentStatus.SUCCEEDED


async def test_duplicate_delivery_does_not_send_second_webhook(
    client, api_key, webhook, relayed, monkeypatch
) -> None:
    monkeypatch.setattr(consumer.random, "random", lambda: 0.1)

    await create_payment(client, api_key, webhook.url("/hook"))
    await outbox_relay.publish_pending()

    await consumer.process(relayed[0])
    await consumer.process(relayed[0])

    assert len(webhook.requests) == 1


async def test_webhook_is_retried_until_success(
    client, api_key, webhook, relayed, monkeypatch
) -> None:
    monkeypatch.setattr(consumer.random, "random", lambda: 0.1)
    webhook.responses.extend([500, 503])

    await create_payment(client, api_key, webhook.url("/hook"))
    await outbox_relay.publish_pending()
    await consumer.process(relayed[0])

    assert len(webhook.requests) == 3


async def test_webhook_client_error_is_not_retried(
    client, api_key, webhook, relayed, monkeypatch
) -> None:
    monkeypatch.setattr(consumer.random, "random", lambda: 0.1)
    webhook.responses.extend([404])

    await create_payment(client, api_key, webhook.url("/hook"))
    await outbox_relay.publish_pending()

    with pytest.raises(WebhookDeliveryError):
        await consumer.process(relayed[0])

    assert len(webhook.requests) == 1


async def test_webhook_failure_sends_event_to_dlq(
    client, api_key, webhook, relayed, session_factory, monkeypatch
) -> None:
    monkeypatch.setattr(consumer.random, "random", lambda: 0.1)
    webhook.responses.extend([500, 500, 500])

    created = await create_payment(client, api_key, webhook.url("/hook"))
    await outbox_relay.publish_pending()

    dlq_messages: list[dict] = []

    async def fake_publish(payload, queue=None, persist=False, headers=None):
        dlq_messages.append({"payload": payload, "queue": queue, "headers": headers})

    monkeypatch.setattr(consumer, "broker", SimpleNamespace(publish=fake_publish))

    message = cast(RabbitMessage, SimpleNamespace(headers={}))
    await consumer.handle_payment(relayed[0], message)

    assert len(webhook.requests) == 3
    assert len(dlq_messages) == 1
    assert dlq_messages[0]["queue"] is consumer.payments_dlq
    assert dlq_messages[0]["headers"]["x-error"] == (
        f"webhook for {created['payment_id']} is not delivered"
    )

    payment = await stored_payment(session_factory, created["payment_id"])
    assert payment.webhook_delivered_at is None


async def test_malformed_event_does_not_break_consumer(session_factory) -> None:
    await consumer.process({"payment_id": str(uuid.uuid4())})
