"""Интеграционные тесты API на реальной БД (отдельная база payments_test)."""

import uuid

import pytest
from sqlalchemy import func, select

from src.models.outbox import Outbox
from src.models.payment import Payment


def payment_body(**overrides) -> dict:
    body = {
        "amount": "1500.50",
        "currency": "RUB",
        "description": "Оплата доступа",
        "metadata": {"order_id": "A-42"},
        "webhook_url": "https://example.com/webhook",
    }
    body.update(overrides)
    return body


def headers(api_key: str, idempotency_key: str | None = None) -> dict:
    result = {"X-API-Key": api_key}
    if idempotency_key:
        result["Idempotency-Key"] = idempotency_key
    return result


async def test_request_without_api_key_is_rejected(client) -> None:
    response = await client.post("/api/v1/payments", json=payment_body())

    assert response.status_code == 401


async def test_request_without_idempotency_key_is_rejected(client, api_key) -> None:
    response = await client.post(
        "/api/v1/payments",
        json=payment_body(),
        headers=headers(api_key),
    )

    assert response.status_code == 422


async def test_create_payment_returns_accepted_payload(client, api_key) -> None:
    key = str(uuid.uuid4())

    response = await client.post(
        "/api/v1/payments",
        json=payment_body(),
        headers=headers(api_key, key),
    )

    assert response.status_code == 202
    body = response.json()
    assert body["status"] == "pending"
    assert uuid.UUID(body["payment_id"])
    assert body["created_at"]


async def test_repeat_with_same_key_returns_same_payment(client, api_key) -> None:
    key = str(uuid.uuid4())

    first = await client.post(
        "/api/v1/payments", json=payment_body(), headers=headers(api_key, key)
    )
    second = await client.post(
        "/api/v1/payments", json=payment_body(), headers=headers(api_key, key)
    )

    assert first.json()["payment_id"] == second.json()["payment_id"]


async def test_repeat_with_changed_body_returns_conflict(client, api_key) -> None:
    key = str(uuid.uuid4())

    await client.post("/api/v1/payments", json=payment_body(), headers=headers(api_key, key))
    response = await client.post(
        "/api/v1/payments",
        json=payment_body(amount="1.00"),
        headers=headers(api_key, key),
    )

    assert response.status_code == 409


async def test_get_payment_returns_details(client, api_key) -> None:
    created = await client.post(
        "/api/v1/payments",
        json=payment_body(),
        headers=headers(api_key, str(uuid.uuid4())),
    )
    payment_id = created.json()["payment_id"]

    response = await client.get(f"/api/v1/payments/{payment_id}", headers=headers(api_key))

    assert response.status_code == 200
    body = response.json()
    assert body["id"] == payment_id
    assert body["amount"] == "1500.50"
    assert body["currency"] == "RUB"
    assert body["status"] == "pending"
    assert body["metadata"] == {"order_id": "A-42"}
    assert body["webhook_url"] == "https://example.com/webhook"
    assert body["processed_at"] is None


async def test_get_unknown_payment_returns_not_found(client, api_key) -> None:
    response = await client.get(f"/api/v1/payments/{uuid.uuid4()}", headers=headers(api_key))

    assert response.status_code == 404


async def test_get_invalid_uuid_returns_validation_error(client, api_key) -> None:
    response = await client.get("/api/v1/payments/not-a-uuid", headers=headers(api_key))

    assert response.status_code == 422


@pytest.mark.parametrize(
    "overrides",
    [
        {"currency": "GBP"},
        {"amount": "-10.00"},
        {"amount": "0"},
        {"amount": "abc"},
    ],
)
async def test_invalid_payload_is_rejected(client, api_key, overrides) -> None:
    response = await client.post(
        "/api/v1/payments",
        json=payment_body(**overrides),
        headers=headers(api_key, str(uuid.uuid4())),
    )

    assert response.status_code == 422


async def test_create_writes_payment_and_outbox_atomically(
    client, api_key, session_factory
) -> None:
    key = str(uuid.uuid4())

    created = await client.post(
        "/api/v1/payments", json=payment_body(), headers=headers(api_key, key)
    )
    payment_id = created.json()["payment_id"]

    async with session_factory() as session:
        payments = await session.scalar(select(func.count()).select_from(Payment))
        events = (await session.scalars(select(Outbox))).all()

    assert payments == 1
    assert len(events) == 1
    assert events[0].event_type == "payment.created"
    assert events[0].aggregate_id == uuid.UUID(payment_id)
    assert events[0].payload["payment_id"] == payment_id
