"""Юнит-тесты логики консьюмера: пропуски, выбор статуса, ретраи, DLQ."""

from types import SimpleNamespace
from typing import cast
from uuid import uuid4

import pytest
from faststream.rabbit import RabbitMessage

from src.models.payment import PaymentStatus
from src.worker import consumer


def fake_message(headers: dict | None = None) -> RabbitMessage:
    return cast(RabbitMessage, SimpleNamespace(headers=headers or {}))


def record_notify(notified: list[object], delivered: bool = True):
    async def notify(payment) -> bool:
        notified.append(payment)
        return delivered

    return notify


def make_payment(
    status: PaymentStatus = PaymentStatus.PENDING,
    webhook_url: str | None = None,
) -> SimpleNamespace:
    return SimpleNamespace(
        id=uuid4(),
        status=status,
        webhook_url=webhook_url,
        webhook_delivered_at=None,
    )


@pytest.fixture
def no_sleep(monkeypatch):
    async def fake_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr(consumer, "asyncio", SimpleNamespace(sleep=fake_sleep))


@pytest.fixture
def published(monkeypatch) -> list[dict]:
    calls: list[dict] = []

    async def fake_publish(payload, queue=None, persist=False, headers=None):
        calls.append({"payload": payload, "queue": queue, "headers": headers})

    monkeypatch.setattr(consumer, "broker", SimpleNamespace(publish=fake_publish))
    return calls


async def test_unknown_payment_is_skipped(monkeypatch) -> None:
    notified: list[object] = []

    async def no_payment(_payment_id):
        return None

    monkeypatch.setattr(consumer, "load_payment", no_payment)
    monkeypatch.setattr(consumer, "notify", record_notify(notified))

    await consumer.process({"payment_id": str(uuid4())})

    assert notified == []


async def test_already_processed_payment_is_skipped(monkeypatch) -> None:
    notified: list[object] = []
    completed: list[object] = []

    async def finished(_payment_id):
        return make_payment(PaymentStatus.SUCCEEDED)

    async def complete(*args):
        completed.append(args)

    monkeypatch.setattr(consumer, "load_payment", finished)
    monkeypatch.setattr(consumer, "complete_payment", complete)
    monkeypatch.setattr(consumer, "notify", record_notify(notified))

    await consumer.process({"payment_id": str(uuid4())})

    assert completed == []
    assert notified == []


@pytest.mark.parametrize(
    ("random_value", "expected"),
    [(0.5, PaymentStatus.SUCCEEDED), (0.95, PaymentStatus.FAILED)],
)
async def test_status_depends_on_success_rate(
    monkeypatch, no_sleep, random_value, expected
) -> None:
    payment = make_payment(webhook_url="http://hook.test/notify")
    captured: list[PaymentStatus] = []
    notified: list[object] = []
    delivered: list[object] = []

    async def load(_payment_id):
        return payment

    async def complete(_payment_id, status):
        captured.append(status)
        return SimpleNamespace(**{**payment.__dict__, "status": status})

    async def mark_delivered(payment_id):
        delivered.append(payment_id)

    monkeypatch.setattr(consumer, "load_payment", load)
    monkeypatch.setattr(consumer, "complete_payment", complete)
    monkeypatch.setattr(consumer, "mark_webhook_delivered", mark_delivered)
    monkeypatch.setattr(consumer, "notify", record_notify(notified))
    monkeypatch.setattr(consumer.random, "random", lambda: random_value)
    monkeypatch.setattr(consumer.random, "uniform", lambda low, high: 0.0)

    await consumer.process({"payment_id": str(payment.id)})

    assert captured == [expected]
    assert len(notified) == 1
    assert delivered == [payment.id]


async def test_failure_republishes_message_with_attempt_header(
    monkeypatch, no_sleep, published
) -> None:
    async def boom(_payload):
        raise RuntimeError("db is down")

    monkeypatch.setattr(consumer, "process", boom)

    await consumer.handle_payment({"payment_id": "x"}, fake_message())

    assert len(published) == 1
    assert published[0]["queue"] is consumer.payments_new_queue
    assert published[0]["headers"] == {"x-attempt": 1}


async def test_webhook_failure_moves_event_to_dlq(monkeypatch, no_sleep, published) -> None:
    async def failing_process(_payload):
        raise consumer.WebhookDeliveryError("p-1")

    monkeypatch.setattr(consumer, "process", failing_process)

    await consumer.handle_payment({"payment_id": "x"}, fake_message())

    assert len(published) == 1
    assert published[0]["queue"] is consumer.payments_dlq
    assert published[0]["headers"]["x-attempt"] == 1
    assert "webhook" in published[0]["headers"]["x-error"]


async def test_third_failure_moves_message_to_dlq(monkeypatch, no_sleep, published) -> None:
    async def boom(_payload):
        raise RuntimeError("db is down")

    monkeypatch.setattr(consumer, "process", boom)

    await consumer.handle_payment({"payment_id": "x"}, fake_message({"x-attempt": 2}))

    assert len(published) == 1
    assert published[0]["queue"] is consumer.payments_dlq
    assert published[0]["headers"]["x-attempt"] == consumer.ATTEMPTS
    assert "db is down" in published[0]["headers"]["x-error"]
