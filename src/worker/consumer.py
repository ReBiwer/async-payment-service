import asyncio
import logging
import random
import signal
import uuid

from faststream.rabbit import RabbitMessage

from src.broker.rabbit import broker, declare_topology, payments_dlq, payments_new_queue
from src.db.db import SessionLocal
from src.log_config import configure_logging
from src.models.payment import Payment, PaymentStatus
from src.repositories.payments import PaymentsRepository
from src.worker.webhook import notify

logger = logging.getLogger(__name__)

ATTEMPTS = 3
SUCCESS_RATE = 0.9
PROCESSING_MIN = 2.0
PROCESSING_MAX = 5.0


async def load_payment(payment_id: uuid.UUID) -> Payment | None:
    """Читает платёж в отдельной короткой сессии."""
    async with SessionLocal() as session:
        return await PaymentsRepository(session).get(payment_id)


async def complete_payment(
    payment_id: uuid.UUID, status: PaymentStatus
) -> Payment | None:
    """Фиксирует финальный статус платежа в отдельной транзакции."""
    async with SessionLocal() as session:
        return await PaymentsRepository(session).complete(payment_id, status)


async def process(payload: dict) -> None:
    """Эмулирует обработку платежа и уведомляет клиента."""
    payment = await load_payment(uuid.UUID(payload["payment_id"]))
    if payment is None:
        logger.warning("payment %s is not found", payload["payment_id"])
        return

    if payment.status is not PaymentStatus.PENDING:
        logger.info(
            "payment %s is already processed: %s", payment.id, payment.status.value
        )
        return

    await asyncio.sleep(random.uniform(PROCESSING_MIN, PROCESSING_MAX))
    status = (
        PaymentStatus.SUCCEEDED
        if random.random() < SUCCESS_RATE
        else PaymentStatus.FAILED
    )

    processed = await complete_payment(payment.id, status)
    if processed is None:
        logger.info("payment %s was completed by another consumer", payment.id)
        return

    logger.info("payment %s is %s", processed.id, processed.status.value)
    await notify(processed)


@broker.subscriber(payments_new_queue)
async def handle_payment(payload: dict, message: RabbitMessage) -> None:
    """Обрабатывает событие, переотправляя его при сбое и уводя в DLQ после третьей попытки."""
    attempt = int((message.headers or {}).get("x-attempt", 0)) + 1

    try:
        await process(payload)
    except Exception as exc:
        if attempt >= ATTEMPTS:
            logger.exception(
                "payment %s failed after %s attempts, moving to DLQ",
                payload.get("payment_id"),
                attempt,
            )
            await broker.publish(
                payload,
                queue=payments_dlq,
                persist=True,
                headers={"x-attempt": attempt, "x-error": str(exc)[:500]},
            )
            return

        logger.warning(
            "payment %s failed on attempt %s: %s",
            payload.get("payment_id"),
            attempt,
            exc,
        )
        await asyncio.sleep(2**attempt)
        await broker.publish(
            payload,
            queue=payments_new_queue,
            persist=True,
            headers={"x-attempt": attempt},
        )


async def run() -> None:
    """Поднимает консьюмер и держит его до сигнала остановки."""
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()

    def shutdown(*_: object) -> None:
        loop.call_soon_threadsafe(stop.set)

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    await broker.start()
    await declare_topology()
    logger.info("consumer started")

    try:
        await stop.wait()
    finally:
        await broker.stop()
        logger.info("consumer stopped")


if __name__ == "__main__":
    configure_logging()
    asyncio.run(run())
