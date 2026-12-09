"""Юнит-тесты правил сравнения запроса с сохранённым платежом."""

from decimal import Decimal
from types import SimpleNamespace
from typing import cast
from uuid import uuid4

import pytest

from src.models.payment import Currency, Payment
from src.repositories.payments import IdempotencyConflictError, PaymentsRepository
from src.schemas.payments import PaymentCreate


def make_payment() -> Payment:
    return cast(
        Payment,
        SimpleNamespace(
            id=uuid4(),
            amount=Decimal("100.00"),
            currency=Currency.RUB,
            description="оплата",
            metadata_={"order": "1"},
            webhook_url="http://hook.test/notify",
        ),
    )


def make_payload(**overrides) -> PaymentCreate:
    data = {
        "amount": Decimal(100),
        "currency": Currency.RUB,
        "description": "оплата",
        "metadata": {"order": "1"},
        "webhook_url": "http://hook.test/notify",
    }
    data.update(overrides)
    return PaymentCreate(**data)


def test_same_payload_passes() -> None:
    PaymentsRepository._ensure_same_payload(make_payment(), make_payload(), "key")


@pytest.mark.parametrize(
    "overrides",
    [
        {"amount": Decimal("101.00")},
        {"currency": Currency.USD},
        {"description": "другое описание"},
        {"metadata": {"order": "2"}},
        {"webhook_url": "http://other.test/notify"},
    ],
)
def test_changed_payload_raises_conflict(overrides) -> None:
    with pytest.raises(IdempotencyConflictError):
        PaymentsRepository._ensure_same_payload(make_payment(), make_payload(**overrides), "key")


def test_missing_metadata_matches_empty_metadata() -> None:
    payment = make_payment()
    payment.metadata_ = None

    PaymentsRepository._ensure_same_payload(payment, make_payload(metadata=None), "key")
