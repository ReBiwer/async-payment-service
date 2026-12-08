from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from src.models.outbox import Outbox, OutboxStatus


class OutboxRepository:
    """Доступ к таблице outbox: выборка пачки, отметки о публикации и попытках."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def lock_pending(self, limit: int) -> list[Outbox]:
        """Берёт пачку неопубликованных событий под блокировку строк."""
        stmt = (
            select(Outbox)
            .where(Outbox.status == OutboxStatus.NEW)
            .order_by(Outbox.created_at)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        return list((await self._session.scalars(stmt)).all())

    def mark_published(self, event: Outbox) -> None:
        """Помечает событие отправленным в брокер."""
        event.status = OutboxStatus.PUBLISHED
        event.published_at = datetime.now(UTC)

    @staticmethod
    def mark_attempt_failed(event: Outbox) -> None:
        """Считает неудачную попытку публикации, оставляя событие в очереди outbox."""
        event.attempts += 1
