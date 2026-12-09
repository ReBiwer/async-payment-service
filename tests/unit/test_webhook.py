"""Юнит-тесты отправки webhook: ретраи, отказ, отсутствие URL."""

from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from typing import Self, cast
from uuid import uuid4

import httpx
import pytest

from src.models.payment import Currency, Payment, PaymentStatus
from src.worker import webhook


def make_payment(webhook_url: str | None = "http://hook.test/notify") -> Payment:
    return cast(
        Payment,
        SimpleNamespace(
            id=uuid4(),
            amount=Decimal("1500.50"),
            currency=Currency.RUB,
            status=PaymentStatus.SUCCEEDED,
            webhook_url=webhook_url,
            processed_at=datetime(2026, 12, 9, 10, 0, tzinfo=UTC),
        ),
    )


class FakeResponse:
    def __init__(self, status_code: int) -> None:
        self.status_code = status_code

    @property
    def is_success(self) -> bool:
        return 200 <= self.status_code < 300


class FakeClient:
    def __init__(self, statuses: list[int] | None = None, error: Exception | None = None) -> None:
        self.statuses = list(statuses or [])
        self.error = error
        self.calls = 0

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args: object) -> bool:
        return False

    async def post(self, url: str, json: dict) -> FakeResponse:
        self.calls += 1
        if self.error is not None:
            raise self.error
        status = self.statuses.pop(0) if self.statuses else 200
        return FakeResponse(status)


@pytest.fixture
def delays(monkeypatch):
    recorded: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        recorded.append(seconds)

    monkeypatch.setattr(webhook, "asyncio", SimpleNamespace(sleep=fake_sleep))
    return recorded


def install_client(monkeypatch, client: FakeClient) -> None:
    monkeypatch.setattr(webhook.httpx, "AsyncClient", lambda **_: client)


async def test_notify_returns_true_on_first_success(monkeypatch, delays) -> None:
    client = FakeClient([200])
    install_client(monkeypatch, client)

    assert await webhook.notify(make_payment()) is True
    assert client.calls == 1
    assert delays == []


async def test_notify_retries_server_errors_then_succeeds(monkeypatch, delays) -> None:
    client = FakeClient([500, 503, 200])
    install_client(monkeypatch, client)

    assert await webhook.notify(make_payment()) is True
    assert client.calls == 3
    assert len(delays) == 2
    assert delays[0] < delays[1]


async def test_notify_does_not_retry_client_error(monkeypatch, delays) -> None:
    client = FakeClient([400])
    install_client(monkeypatch, client)

    assert await webhook.notify(make_payment()) is False
    assert client.calls == 1
    assert delays == []


async def test_notify_retries_timeouts(monkeypatch, delays) -> None:
    client = FakeClient(error=httpx.ConnectTimeout("timeout"))
    install_client(monkeypatch, client)

    assert await webhook.notify(make_payment()) is False
    assert client.calls == webhook.ATTEMPTS
    assert len(delays) == webhook.ATTEMPTS - 1


async def test_notify_gives_up_after_all_attempts(monkeypatch, delays) -> None:
    client = FakeClient([500, 500, 500])
    install_client(monkeypatch, client)

    assert await webhook.notify(make_payment()) is False
    assert client.calls == webhook.ATTEMPTS


async def test_notify_skips_payment_without_url(monkeypatch, delays) -> None:
    client = FakeClient([200])
    install_client(monkeypatch, client)

    assert await webhook.notify(make_payment(webhook_url=None)) is False
    assert client.calls == 0


def test_build_payload_contains_payment_fields() -> None:
    payment = make_payment()

    payload = webhook.build_payload(payment)

    assert payload == {
        "payment_id": str(payment.id),
        "status": "succeeded",
        "amount": "1500.50",
        "currency": "RUB",
        "processed_at": "2026-12-09T10:00:00+00:00",
    }
