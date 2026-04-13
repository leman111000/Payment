import uuid

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.outbox import OutboxEvent
from app.models.payment import Payment
from app.schemas.payment import CreatePaymentRequest, CreatePaymentResponse


class PaymentService:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def create_payment(
        self,
        request: CreatePaymentRequest,
        idempotency_key: str,
    ) -> CreatePaymentResponse:
        result = await self.session.execute(
            select(Payment).where(Payment.idempotency_key == idempotency_key)
        )
        existing = result.scalar_one_or_none()
        if existing is not None:
            return CreatePaymentResponse(
                payment_id=existing.id,
                status=existing.status,  # type: ignore[arg-type]
                created_at=existing.created_at,
            )

        payment_id = str(uuid.uuid4())

        payment = Payment(
            id=payment_id,
            amount=request.amount,
            currency=request.currency.value,
            description=request.description,
            payment_metadata=request.metadata,
            status="pending",
            idempotency_key=idempotency_key,
            webhook_url=request.webhook_url,
        )
        self.session.add(payment)

        self.session.add(
            OutboxEvent(
                id=str(uuid.uuid4()),
                event_type="payment.created",
                payload={
                    "payment_id": payment_id,
                    "amount": str(request.amount),
                    "currency": request.currency.value,
                    "description": request.description,
                    "metadata": request.metadata,
                    "webhook_url": request.webhook_url,
                },
            )
        )

        await self.session.commit()
        await self.session.refresh(payment)

        return CreatePaymentResponse(
            payment_id=payment.id,
            status=payment.status,  # type: ignore[arg-type]
            created_at=payment.created_at,
        )

    async def get_payment(self, payment_id: str) -> Payment | None:
        result = await self.session.execute(
            select(Payment).where(Payment.id == payment_id)
        )
        return result.scalar_one_or_none()
