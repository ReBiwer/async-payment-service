"""Общие фикстуры: отдельная тестовая база, миграции, HTTP-клиент."""

import asyncio
import os
import sys
from collections.abc import AsyncGenerator

os.environ["POSTGRES_DB"] = "payments_test"

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

import pytest
from alembic import command
from alembic.config import Config
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool

from src.db.db import get_session
from src.main import app
from src.settings import settings

BASE_URL = "http://test"


def _admin_url() -> str:
    return f"{settings.URL_POSTGRES.rsplit('/', 1)[0]}/postgres"


async def _create_database() -> None:
    engine = create_async_engine(_admin_url(), isolation_level="AUTOCOMMIT")
    try:
        async with engine.connect() as connection:
            exists = await connection.scalar(
                text("select 1 from pg_database where datname = :name"),
                {"name": settings.POSTGRES_DB},
            )
            if not exists:
                await connection.execute(text(f'create database "{settings.POSTGRES_DB}"'))
    finally:
        await engine.dispose()


def _run_migrations() -> None:
    config = Config("alembic.ini")
    command.upgrade(config, "head")


@pytest.fixture(scope="session", autouse=True)
def prepared_database() -> None:
    asyncio.run(_create_database())
    _run_migrations()


@pytest.fixture(scope="session")
def db_engine():
    engine = create_async_engine(settings.URL_POSTGRES, poolclass=NullPool)
    yield engine
    asyncio.run(engine.dispose())


@pytest.fixture
def session_factory(db_engine) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(db_engine, expire_on_commit=False)


@pytest.fixture(autouse=True)
async def clean_tables(db_engine) -> None:
    async with db_engine.begin() as connection:
        await connection.execute(text("truncate payments, outbox"))


@pytest.fixture(autouse=True)
def workers_use_test_db(monkeypatch, session_factory) -> None:
    """Перенаправляет воркеры на тестовую фабрику сессий, чтобы не делить пул между циклами."""
    from src.worker import consumer as consumer_module
    from src.worker import outbox_relay as relay_module

    monkeypatch.setattr(relay_module, "SessionLocal", session_factory)
    monkeypatch.setattr(consumer_module, "SessionLocal", session_factory)


@pytest.fixture
async def client(session_factory) -> AsyncGenerator[AsyncClient]:
    async def _session_override():
        async with session_factory() as session:
            yield session

    app.dependency_overrides[get_session] = _session_override

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url=BASE_URL) as http_client:
        yield http_client

    app.dependency_overrides.clear()


@pytest.fixture
def api_key() -> str:
    return settings.API_KEY.get_secret_value()
