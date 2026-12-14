import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Header, HTTPException, status

from src.api.depends import RepositoryDep, verify_api_key
from src.metrics import PAYMENTS_CREATED
from src.repositories.payments import IdempotencyConflictError
from src.schemas.payments import PaymentCreate, PaymentCreated, PaymentOut

router = APIRouter(prefix="/api/v1", dependencies=[Depends(verify_api_key)])

IdempotencyKey = Annotated[
    str,
    Header(alias="Idempotency-Key", min_length=1, max_length=255),
]


@router.post(
    "/payments",
    response_model=PaymentCreated,
    status_code=status.HTTP_202_ACCEPTED,
)
async def create_payment_endpoint(
    payload: PaymentCreate,
    idempotency_key: IdempotencyKey,
    repository: RepositoryDep,
) -> PaymentCreated:
    try:
        payment, created = await repository.create(payload, idempotency_key)
    except IdempotencyConflictError:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Idempotency-Key was already used with a different payload",
        ) from None

    if created:
        PAYMENTS_CREATED.inc()

    return PaymentCreated(
        payment_id=payment.id,
        status=payment.status,
        created_at=payment.created_at,
    )


@router.get("/payments/{payment_id}", response_model=PaymentOut)
async def get_payment_endpoint(
    payment_id: uuid.UUID,
    repository: RepositoryDep,
) -> PaymentOut:
    payment = await repository.get(payment_id)
    if payment is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Payment not found",
        )
    return PaymentOut.model_validate(payment)
