"""Интеграционные тесты репозитория: идемпотентность, outbox, переходы статусов."""

import asyncio
import uuid
from decimal import Decimal

from sqlalchemy import func, select

from src.models.outbox import Outbox, OutboxStatus
from src.models.payment import Currency, Payment, PaymentStatus
from src.repositories.payments import IdempotencyConflictError, PaymentsRepository
from src.schemas.payments import PaymentCreate


def payload(amount: str = "100.00") -> PaymentCreate:
    return PaymentCreate(
        amount=Decimal(amount),
        currency=Currency.RUB,
        description="тест",
        metadata={"k": "v"},
        webhook_url="http://hook.test/notify",
    )


async def test_create_writes_payment_with_outbox_event(session_factory) -> None:
    async with session_factory() as session:
        payment, created = await PaymentsRepository(session).create(payload(), "key-1")

    assert created is True
    assert payment.status is PaymentStatus.PENDING
    assert payment.processed_at is None

    async with session_factory() as session:
        event = await session.scalar(select(Outbox))

    assert event is not None
    assert event.status is OutboxStatus.NEW
    assert event.attempts == 0
    assert event.payload["amount"] == "100.00"
    assert event.payload["currency"] == "RUB"


async def test_repeat_with_same_key_returns_existing_payment(session_factory) -> None:
    async with session_factory() as session:
        first, created = await PaymentsRepository(session).create(payload(), "key-2")
    async with session_factory() as session:
        second, created_again = await PaymentsRepository(session).create(payload("100"), "key-2")

    assert created is True
    assert created_again is False
    assert first.id == second.id

    async with session_factory() as session:
        assert await session.scalar(select(func.count()).select_from(Payment)) == 1
        assert await session.scalar(select(func.count()).select_from(Outbox)) == 1


async def test_repeat_with_changed_payload_raises_conflict(session_factory) -> None:
    async with session_factory() as session:
        await PaymentsRepository(session).create(payload(), "key-3")

    async with session_factory() as session:
        try:
            await PaymentsRepository(session).create(payload("200.00"), "key-3")
        except IdempotencyConflictError:
            pass
        else:  # pragma: no cover
            raise AssertionError("ожидался IdempotencyConflictError")


async def test_parallel_requests_create_single_payment(session_factory) -> None:
    key = f"race-{uuid.uuid4()}"

    async def create_once() -> uuid.UUID:
        async with session_factory() as session:
            payment, _ = await PaymentsRepository(session).create(payload(), key)
            return payment.id

    ids = await asyncio.gather(*(create_once() for _ in range(10)))

    assert len(set(ids)) == 1

    async with session_factory() as session:
        assert await session.scalar(select(func.count()).select_from(Payment)) == 1
        assert await session.scalar(select(func.count()).select_from(Outbox)) == 1


async def test_complete_moves_pending_payment_to_final_status(session_factory) -> None:
    async with session_factory() as session:
        payment, _ = await PaymentsRepository(session).create(payload(), "key-4")

    async with session_factory() as session:
        completed = await PaymentsRepository(session).complete(payment.id, PaymentStatus.SUCCEEDED)

    assert completed is not None
    assert completed.status is PaymentStatus.SUCCEEDED
    assert completed.processed_at is not None


async def test_complete_ignores_already_processed_payment(session_factory) -> None:
    async with session_factory() as session:
        payment, _ = await PaymentsRepository(session).create(payload(), "key-5")

    async with session_factory() as session:
        await PaymentsRepository(session).complete(payment.id, PaymentStatus.SUCCEEDED)
    async with session_factory() as session:
        again = await PaymentsRepository(session).complete(payment.id, PaymentStatus.FAILED)

    assert again is None

    async with session_factory() as session:
        stored = await session.get(Payment, payment.id)
        assert stored is not None
        assert stored.status is PaymentStatus.SUCCEEDED


async def test_parallel_complete_has_single_winner(session_factory) -> None:
    async with session_factory() as session:
        payment, _ = await PaymentsRepository(session).create(payload(), "key-race")

    async def finish(status: PaymentStatus) -> Payment | None:
        async with session_factory() as session:
            return await PaymentsRepository(session).complete(payment.id, status)

    results = await asyncio.gather(
        finish(PaymentStatus.SUCCEEDED),
        finish(PaymentStatus.FAILED),
        finish(PaymentStatus.SUCCEEDED),
        finish(PaymentStatus.FAILED),
    )

    winners = [result for result in results if result is not None]
    assert len(winners) == 1

    async with session_factory() as session:
        stored = await session.get(Payment, payment.id)
        assert stored is not None
        assert stored.status is winners[0].status


async def test_mark_webhook_delivered_sets_timestamp(session_factory) -> None:
    async with session_factory() as session:
        payment, _ = await PaymentsRepository(session).create(payload(), "key-hook")
        await PaymentsRepository(session).complete(payment.id, PaymentStatus.SUCCEEDED)

    async with session_factory() as session:
        await PaymentsRepository(session).mark_webhook_delivered(payment.id)

    async with session_factory() as session:
        stored = await session.get(Payment, payment.id)
        assert stored is not None
        assert stored.webhook_delivered_at is not None
