import asyncio
import logging
import random
from datetime import datetime, timezone
from typing import Any

import aio_pika
import httpx
from faststream import FastStream, Logger
from faststream.rabbit import (
    ExchangeType,
    RabbitBroker,
    RabbitExchange,
    RabbitMessage,
    RabbitQueue,
)
from sqlalchemy import select, update

from app.config import settings
from app.database import async_session_factory
from app.models.payment import Payment

logger = logging.getLogger(__name__)

_RETRY_DELAYS_MS = (1_000, 2_000, 4_000)
MAX_RETRIES = len(_RETRY_DELAYS_MS)

GATEWAY_SUCCESS_RATE = 0.9
GATEWAY_MIN_DELAY = 2.0
GATEWAY_MAX_DELAY = 5.0
WEBHOOK_MAX_RETRIES = 3

payments_exchange = RabbitExchange(
    settings.payments_exchange,
    type=ExchangeType.DIRECT,
    durable=True,
)

payments_queue = RabbitQueue(
    settings.payments_queue,
    durable=True,
    routing_key=settings.payments_queue,
    arguments={
        "x-dead-letter-exchange": settings.payments_dlx,
        "x-dead-letter-routing-key": settings.payments_dlq,
    },
)

broker = RabbitBroker(settings.rabbitmq_url)
app = FastStream(broker)


async def _setup_topology() -> None:
    for attempt in range(1, 31):
        try:
            connection = await aio_pika.connect_robust(settings.rabbitmq_url)
            async with connection:
                channel = await connection.channel()

                main_ex = await channel.declare_exchange(
                    settings.payments_exchange,
                    aio_pika.ExchangeType.DIRECT,
                    durable=True,
                )
                dlx = await channel.declare_exchange(
                    settings.payments_dlx,
                    aio_pika.ExchangeType.DIRECT,
                    durable=True,
                )

                dlq = await channel.declare_queue(settings.payments_dlq, durable=True)
                await dlq.bind(dlx, routing_key=settings.payments_dlq)

                for i, ttl_ms in enumerate(_RETRY_DELAYS_MS, start=1):
                    rq = await channel.declare_queue(
                        f"payments.retry.{i}",
                        durable=True,
                        arguments={
                            "x-message-ttl": ttl_ms,
                            "x-dead-letter-exchange": settings.payments_exchange,
                            "x-dead-letter-routing-key": settings.payments_queue,
                        },
                    )
                    await rq.bind(main_ex, routing_key=f"payments.retry.{i}")

            logger.info("RabbitMQ topology ready")
            return
        except Exception as exc:
            if attempt == 30:
                raise
            logger.warning("Topology setup attempt %d/30: %s", attempt, exc)
            await asyncio.sleep(2)


@app.on_startup
async def on_startup() -> None:
    await _setup_topology()


async def _send_webhook(url: str, payload: dict[str, Any]) -> None:
    last_exc: Exception | None = None
    for attempt in range(WEBHOOK_MAX_RETRIES):
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.post(url, json=payload)
                resp.raise_for_status()
                return
        except Exception as exc:
            last_exc = exc
            if attempt < WEBHOOK_MAX_RETRIES - 1:
                await asyncio.sleep(2**attempt)
    raise RuntimeError(f"Webhook failed after {WEBHOOK_MAX_RETRIES} attempts: {last_exc}")


@broker.subscriber(payments_queue, exchange=payments_exchange, no_ack=True)
async def handle_payment(body: dict, msg: RabbitMessage, logger: Logger) -> None:  # type: ignore[override]
    payment_id: str = body.get("payment_id", "<unknown>")
    retry_count: int = int((msg.headers or {}).get("x-retry-count", 0))

    logger.info("Payment %s attempt %d/%d", payment_id, retry_count + 1, MAX_RETRIES + 1)

    try:
        async with async_session_factory() as session:
            result = await session.execute(
                select(Payment).where(Payment.id == payment_id)
            )
            payment = result.scalar_one_or_none()

        if payment is None:
            logger.warning("Payment %s not found, discarding", payment_id)
            await msg.ack()
            return

        if payment.status != "pending":
            logger.info("Payment %s already %s, skipping", payment_id, payment.status)
            await msg.ack()
            return

        await asyncio.sleep(random.uniform(GATEWAY_MIN_DELAY, GATEWAY_MAX_DELAY))

        new_status = "succeeded" if random.random() < GATEWAY_SUCCESS_RATE else "failed"
        processed_at = datetime.now(timezone.utc)

        async with async_session_factory() as session:
            await session.execute(
                update(Payment)
                .where(Payment.id == payment_id)
                .values(status=new_status, processed_at=processed_at)
            )
            await session.commit()

        logger.info("Payment %s → %s", payment_id, new_status)

        await _send_webhook(
            body["webhook_url"],
            {
                "payment_id": payment_id,
                "status": new_status,
                "amount": body.get("amount"),
                "currency": body.get("currency"),
                "processed_at": processed_at.isoformat(),
            },
        )

        await msg.ack()

    except Exception as exc:
        logger.error(
            "Payment %s failed (attempt %d/%d): %s",
            payment_id, retry_count + 1, MAX_RETRIES + 1, exc,
        )

        if retry_count < MAX_RETRIES:
            await broker.publish(
                body,
                routing_key=f"payments.retry.{retry_count + 1}",
                exchange=payments_exchange,
                headers={"x-retry-count": retry_count + 1},
            )
            await msg.ack()
            logger.info(
                "Payment %s queued for retry %d/%d (delay %dms)",
                payment_id, retry_count + 1, MAX_RETRIES,
                _RETRY_DELAYS_MS[retry_count],
            )
        else:
            logger.error("Payment %s exhausted retries → DLQ", payment_id)
            await msg.nack(requeue=False)


if __name__ == "__main__":
    asyncio.run(app.run())
