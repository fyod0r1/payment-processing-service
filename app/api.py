import uuid

from fastapi import APIRouter, Depends, Header, HTTPException, Response, status

from app.models import Payment
from app.schemas import PaymentAccepted, PaymentCreate, PaymentDetail
from app.security import require_api_key
from app.services.payments import IdempotencyConflictError, create_payment, get_payment
from app.unit_of_work import SqlAlchemyUnitOfWork, create_uow

router = APIRouter(
    prefix="/api/v1/payments", tags=["payments"], dependencies=[Depends(require_api_key)]
)


@router.post("", response_model=PaymentAccepted, status_code=status.HTTP_202_ACCEPTED)
async def create_payment_endpoint(
    payload: PaymentCreate,
    response: Response,
    idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=255),
    uow: SqlAlchemyUnitOfWork = Depends(create_uow),
) -> PaymentAccepted:
    try:
        payment = await create_payment(uow, payload, idempotency_key)
    except IdempotencyConflictError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Idempotency key was already used with a different payload",
        ) from exc
    response.headers["Location"] = f"/api/v1/payments/{payment.id}"
    return PaymentAccepted(
        payment_id=payment.id, status=payment.status, created_at=payment.created_at
    )


@router.get("/{payment_id}", response_model=PaymentDetail)
async def get_payment_endpoint(
    payment_id: uuid.UUID,
    uow: SqlAlchemyUnitOfWork = Depends(create_uow),
) -> Payment:
    payment = await get_payment(uow, payment_id)
    if payment is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Payment not found")
    return payment
