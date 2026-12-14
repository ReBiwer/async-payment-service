"""Эндпоинты проверки живости и готовности сервиса."""

import asyncio
import logging
from collections.abc import Awaitable, Callable

import aio_pika
from fastapi import APIRouter, Response, status
from sqlalchemy import text

from src.db.db import engine
from src.settings import settings

logger = logging.getLogger(__name__)

router = APIRouter(tags=["health"])

CHECK_TIMEOUT = 3.0


async def _check_database() -> None:
    """Проверяет доступность PostgreSQL простым запросом."""
    async with engine.connect() as connection:
        await connection.execute(text("select 1"))


async def _check_rabbitmq() -> None:
    """Проверяет доступность RabbitMQ установкой соединения."""
    connection = await aio_pika.connect_robust(settings.URL_RABBIT, timeout=CHECK_TIMEOUT)
    try:
        await connection.ready()
    finally:
        await connection.close()


async def _run_check(check: Callable[[], Awaitable[None]]) -> str:
    """Запускает проверку с таймаутом и возвращает её результат в виде строки."""
    try:
        await asyncio.wait_for(check(), timeout=CHECK_TIMEOUT)
    except Exception:
        logger.warning("readiness check failed", exc_info=True)
        return "error"
    return "ok"


@router.get("/health")
async def health() -> dict[str, str]:
    """Liveness: процесс жив и отвечает на запросы."""
    return {"status": "ok"}


@router.get("/ready")
async def ready(response: Response) -> dict[str, object]:
    """Readiness: доступны ли PostgreSQL и RabbitMQ."""
    database, rabbitmq = await asyncio.gather(
        _run_check(_check_database),
        _run_check(_check_rabbitmq),
    )
    checks = {"database": database, "rabbitmq": rabbitmq}
    is_ready = all(result == "ok" for result in checks.values())

    response.status_code = status.HTTP_200_OK if is_ready else status.HTTP_503_SERVICE_UNAVAILABLE
    return {"status": "ready" if is_ready else "not ready", "checks": checks}
