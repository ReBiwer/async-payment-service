"""Ретранслятор outbox: переносит неопубликованные события в RabbitMQ."""

import asyncio
import logging
import signal

from src.broker.rabbit import broker, declare_topology, payments_new_queue
from src.db.db import SessionLocal
from src.log_config import configure_logging
from src.repositories.outbox import OutboxRepository
from src.settings import settings

logger = logging.getLogger(__name__)


async def publish_pending() -> int:
    """Публикует одну пачку событий и возвращает число отправленных."""
    published = 0

    async with SessionLocal() as session, session.begin():
        repository = OutboxRepository(session)
        events = await repository.lock_pending(settings.OUTBOX_BATCH_SIZE)

        for event in events:
            try:
                await broker.publish(
                    event.payload, queue=payments_new_queue, persist=True
                )
            except Exception:
                logger.exception("outbox event %s was not published", event.id)
                repository.mark_attempt_failed(event)
                continue

            repository.mark_published(event)
            published += 1

    if published:
        logger.info("published %s outbox events", published)

    return published


async def run(stop: asyncio.Event | None = None) -> None:
    """Крутит цикл публикации до получения сигнала остановки."""
    stop = stop or asyncio.Event()
    loop = asyncio.get_running_loop()

    def shutdown(*_: object) -> None:
        loop.call_soon_threadsafe(stop.set)

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    await broker.start()
    await declare_topology()
    logger.info("outbox relay started")

    try:
        while not stop.is_set():
            if await publish_pending():
                continue

            try:
                await asyncio.wait_for(
                    stop.wait(), timeout=settings.OUTBOX_POLL_INTERVAL
                )
            except TimeoutError:
                pass
    finally:
        await broker.stop()
        logger.info("outbox relay stopped")


if __name__ == "__main__":
    configure_logging()
    asyncio.run(run())
