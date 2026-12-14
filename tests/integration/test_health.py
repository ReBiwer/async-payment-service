"""Интеграционные тесты служебных эндпоинтов: health, ready, metrics, request id."""

import uuid

from src.api import health


async def test_health_returns_ok_without_api_key(client) -> None:
    response = await client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


async def test_ready_reports_available_dependencies(client) -> None:
    response = await client.get("/ready")

    assert response.status_code == 200
    assert response.json() == {
        "status": "ready",
        "checks": {"database": "ok", "rabbitmq": "ok"},
    }


async def test_ready_returns_503_when_dependency_is_down(client, monkeypatch) -> None:
    async def broken() -> None:
        raise RuntimeError("database is down")

    monkeypatch.setattr(health, "_check_database", broken)

    response = await client.get("/ready")

    assert response.status_code == 503
    assert response.json()["checks"]["database"] == "error"
    assert response.json()["checks"]["rabbitmq"] == "ok"


async def test_request_id_is_generated_and_echoed(client) -> None:
    generated = await client.get("/health")
    assert generated.headers["X-Request-ID"]

    forwarded = await client.get("/health", headers={"X-Request-ID": "req-123"})
    assert forwarded.headers["X-Request-ID"] == "req-123"


async def test_metrics_exposes_counters(client, api_key) -> None:
    await client.post(
        "/api/v1/payments",
        json={"amount": "10.00", "currency": "RUB", "description": "metrics"},
        headers={"X-API-Key": api_key, "Idempotency-Key": str(uuid.uuid4())},
    )

    response = await client.get("/metrics")

    assert response.status_code == 200
    assert "http_requests_total" in response.text
    assert "payments_created_total" in response.text
