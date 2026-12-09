"""Интеграционные тесты ретранслятора outbox на реальной БД."""

import asyncio
from decimal import Decimal
from types import SimpleNamespace

import pytest
from sqlalchemy import select

from src.models.outbox import Outbox, OutboxStatus
from src.models.payment import Currency
from src.repositories.payments import PaymentsRepository
from src.schemas.payments import PaymentCreate
from src.worker import outbox_relay


def payload() -> PaymentCreate:
    return PaymentCreate(amount=Decimal("10.00"), currency=Currency.RUB, description="relay")


async def create_payments(session_factory, count: int) -> list[Outbox]:
    async with session_factory() as session:
        repository = PaymentsRepository(session)
        for index in range(count):
            await repository.create(payload(), f"relay-{index}")

    async with session_factory() as session:
        return list((await session.scalars(select(Outbox))).all())


@pytest.fixture
def published(monkeypatch) -> list[dict]:
    calls: list[dict] = []

    async def publish(message, queue=None, persist=False, headers=None):
        calls.append(message)

    monkeypatch.setattr(outbox_relay, "broker", SimpleNamespace(publish=publish))
    return calls


async def test_publish_pending_marks_events_published(session_factory, published) -> None:
    await create_payments(session_factory, 3)

    sent = await outbox_relay.publish_pending()

    assert sent == 3
    assert len(published) == 3

    async with session_factory() as session:
        events = (await session.scalars(select(Outbox))).all()

    assert all(event.status is OutboxStatus.PUBLISHED for event in events)
    assert all(event.published_at is not None for event in events)


async def test_publish_failure_keeps_event_for_next_tick(session_factory, monkeypatch) -> None:
    await create_payments(session_factory, 2)

    async def fail(*args, **kwargs):
        raise RuntimeError("broker is down")

    monkeypatch.setattr(outbox_relay, "broker", SimpleNamespace(publish=fail))

    sent = await outbox_relay.publish_pending()

    assert sent == 0

    async with session_factory() as session:
        events = (await session.scalars(select(Outbox))).all()

    assert all(event.status is OutboxStatus.NEW for event in events)
    assert all(event.attempts == 1 for event in events)
    assert all(event.published_at is None for event in events)


async def test_two_relays_do_not_duplicate_events(session_factory, published) -> None:
    await create_payments(session_factory, 5)

    results = await asyncio.gather(
        outbox_relay.publish_pending(),
        outbox_relay.publish_pending(),
    )

    assert sum(results) == 5
    assert len({event["payment_id"] for event in published}) == 5


async def test_nothing_to_publish_returns_zero(session_factory, published) -> None:
    assert await outbox_relay.publish_pending() == 0
    assert published == []
