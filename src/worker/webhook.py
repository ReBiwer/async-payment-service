import asyncio
import logging
import random

import httpx

from src.models.payment import Payment
from src.settings import settings

logger = logging.getLogger(__name__)

ATTEMPTS = 3
BASE_DELAY = 1.0
JITTER = 0.5
RETRYABLE_STATUSES = frozenset({408, 429})


class WebhookDeliveryError(Exception):
    """Webhook не доставлен после всех попыток отправки."""

    def __init__(self, payment_id: object) -> None:
        self.payment_id = payment_id
        super().__init__(f"webhook for {payment_id} is not delivered")


def build_payload(payment: Payment) -> dict:
    """Собирает тело уведомления для клиента."""
    return {
        "payment_id": str(payment.id),
        "status": payment.status.value,
        "amount": str(payment.amount),
        "currency": payment.currency.value,
        "processed_at": payment.processed_at.isoformat() if payment.processed_at else None,
    }


async def notify(payment: Payment) -> bool:
    """Отправляет уведомление с тремя попытками и экспоненциальной задержкой."""
    if not payment.webhook_url:
        return False

    payload = build_payload(payment)

    async with httpx.AsyncClient(timeout=settings.WEBHOOK_TIMEOUT) as client:
        for attempt in range(1, ATTEMPTS + 1):
            try:
                response = await client.post(payment.webhook_url, json=payload)
            except httpx.HTTPError as exc:
                logger.warning(
                    "webhook for %s failed on attempt %s: %s",
                    payment.id,
                    attempt,
                    exc,
                )
            else:
                if response.is_success:
                    return True

                retryable = (
                    response.status_code >= 500 or response.status_code in RETRYABLE_STATUSES
                )
                if not retryable:
                    logger.error(
                        "webhook for %s rejected with %s",
                        payment.id,
                        response.status_code,
                    )
                    return False

            if attempt < ATTEMPTS:
                await asyncio.sleep(BASE_DELAY * 2 ** (attempt - 1) + random.random() * JITTER)

    logger.error("webhook for %s was not delivered after %s attempts", payment.id, ATTEMPTS)
    return False
