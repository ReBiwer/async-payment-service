from typing import Annotated

from fastapi import Depends, Header, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession

from src.db.db import get_session
from src.repositories.payments import PaymentsRepository
from src.settings import settings


async def verify_api_key(
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
) -> None:
    expected = settings.API_KEY.get_secret_value()
    if x_api_key is None or x_api_key != expected:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing API Key",
        )


def get_payments_repository(
    session: Annotated[AsyncSession, Depends(get_session)],
) -> PaymentsRepository:
    return PaymentsRepository(session)


RepositoryDep = Annotated[PaymentsRepository, Depends(get_payments_repository)]
