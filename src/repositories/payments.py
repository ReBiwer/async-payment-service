import uuid
from datetime import UTC, datetime

from sqlalchemy import select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from src.models.outbox import Outbox
from src.models.payment import Payment, PaymentStatus
from src.schemas.payments import PaymentCreate


class IdempotencyConflictError(Exception):
    def __init__(self, idempotency_key: str) -> None:
        self.idempotency_key = idempotency_key
        super().__init__(f"idempotency key {idempotency_key} is already in use")


class PaymentsRepository:
    """Хранилище платежей: платёж и событие outbox пишутся одной транзакцией."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get(self, payment_id: uuid.UUID) -> Payment | None:
        """Возвращает платёж по id или None, если такого нет."""
        return await self._session.get(Payment, payment_id)

    async def get_by_idempotency_key(self, idempotency_key: str) -> Payment | None:
        """Ищет платёж, созданный с этим Idempotency-Key."""
        stmt = select(Payment).where(Payment.idempotency_key == idempotency_key)
        return await self._session.scalar(stmt)

    async def complete(self, payment_id: uuid.UUID, status: PaymentStatus) -> Payment | None:
        """Атомарно переводит платёж из pending в финальный статус.

        Статус меняется одним UPDATE с условием status = 'pending', поэтому из двух
        одновременных консьюмеров строку обновит только один. Возвращает None,
        если платежа нет или его уже обработали.
        """
        stmt = (
            update(Payment)
            .where(Payment.id == payment_id, Payment.status == PaymentStatus.PENDING)
            .values(status=status, processed_at=datetime.now(UTC))
            .returning(Payment)
        )
        async with self._session.begin():
            return await self._session.scalar(stmt)

    async def mark_webhook_delivered(self, payment_id: uuid.UUID) -> None:
        """Фиксирует время успешной доставки webhook для платежа."""
        stmt = (
            update(Payment)
            .where(Payment.id == payment_id)
            .values(webhook_delivered_at=datetime.now(UTC))
        )
        async with self._session.begin():
            await self._session.execute(stmt)

    async def create(
        self,
        payload: PaymentCreate,
        idempotency_key: str,
    ) -> tuple[Payment, bool]:
        """Создаёт платёж и событие outbox в одной транзакции.

        При повторном ключе возвращает уже существующий платёж с флагом False,
        а если тело запроса отличается — бросает IdempotencyConflictError.
        """
        try:
            async with self._session.begin():
                existing = await self.get_by_idempotency_key(idempotency_key)
                if existing is not None:
                    self._ensure_same_payload(existing, payload, idempotency_key)
                    return existing, False

                payment = Payment(
                    id=uuid.uuid4(),
                    amount=payload.amount,
                    currency=payload.currency,
                    description=payload.description,
                    metadata_=payload.metadata,
                    idempotency_key=idempotency_key,
                    webhook_url=payload.webhook_url,
                )
                self._session.add(payment)
                self._session.add(self._build_event(payment))
        except IntegrityError:
            # Параллельный запрос успел вставить тот же ключ — отдаём его платёж.
            existing = await self.get_by_idempotency_key(idempotency_key)
            if existing is None:
                raise
            self._ensure_same_payload(existing, payload, idempotency_key)
            return existing, False

        return payment, True

    @staticmethod
    def _build_event(payment: Payment) -> Outbox:
        """Собирает событие payment.created для таблицы outbox."""
        return Outbox(
            aggregate_id=payment.id,
            event_type="payment.created",
            payload={
                "payment_id": str(payment.id),
                "amount": str(payment.amount),
                "currency": payment.currency.value,
                "description": payment.description,
                "metadata": payment.metadata_,
                "webhook_url": payment.webhook_url,
            },
        )

    @staticmethod
    def _ensure_same_payload(
        payment: Payment,
        payload: PaymentCreate,
        idempotency_key: str,
    ) -> None:
        """Сверяет тело запроса с сохранённым платежом; при расхождении — конфликт."""
        same = (
            payment.amount == payload.amount
            and payment.currency == payload.currency
            and payment.description == payload.description
            and (payment.metadata_ or {}) == (payload.metadata or {})
            and payment.webhook_url == payload.webhook_url
        )
        if not same:
            raise IdempotencyConflictError(idempotency_key)
