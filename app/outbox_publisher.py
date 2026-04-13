import asyncio
import json
import logging
from datetime import datetime, timezone

import aio_pika
from sqlalchemy import select, update

from app.config import settings
from app.database import async_session_factory
from app.models.outbox import OutboxEvent

logger = logging.getLogger(__name__)


async def _connect_with_retry() -> aio_pika.abc.AbstractRobustConnection:
    for attempt in range(1, 31):
        try:
            connection = await aio_pika.connect_robust(settings.rabbitmq_url)
            logger.info("Outbox publisher connected to RabbitMQ")
            return connection
        except Exception as exc:
            if attempt == 30:
                raise
            logger.warning("RabbitMQ not ready (%d/30): %s", attempt, exc)
            await asyncio.sleep(2)
    raise RuntimeError("unreachable")


async def _setup_exchange(
    channel: aio_pika.abc.AbstractChannel,
) -> aio_pika.abc.AbstractExchange:
    exchange = await channel.declare_exchange(
        settings.payments_exchange,
        aio_pika.ExchangeType.DIRECT,
        durable=True,
    )
    queue = await channel.declare_queue(
        settings.payments_queue,
        durable=True,
        arguments={
            "x-dead-letter-exchange": settings.payments_dlx,
            "x-dead-letter-routing-key": settings.payments_dlq,
        },
    )
    await queue.bind(exchange, routing_key=settings.payments_queue)
    return exchange


async def _poll_once(exchange: aio_pika.abc.AbstractExchange) -> None:
    async with async_session_factory() as session:
        result = await session.execute(
            select(OutboxEvent)
            .where(OutboxEvent.published_at.is_(None))
            .order_by(OutboxEvent.created_at)
            .limit(100)
            .with_for_update(skip_locked=True)
        )
        events = list(result.scalars().all())

        if not events:
            return

        published_ids: list[str] = []
        for event in events:
            try:
                await exchange.publish(
                    aio_pika.Message(
                        body=json.dumps(event.payload).encode(),
                        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                        message_id=event.id,
                        type=event.event_type,
                        headers={"x-retry-count": 0},
                    ),
                    routing_key=settings.payments_queue,
                )
                published_ids.append(event.id)
            except Exception as exc:
                logger.error("Failed to publish outbox event %s: %s", event.id, exc)

        if published_ids:
            await session.execute(
                update(OutboxEvent)
                .where(OutboxEvent.id.in_(published_ids))
                .values(published_at=datetime.now(timezone.utc))
            )
            await session.commit()
            logger.info("Outbox: published %d event(s)", len(published_ids))


async def _publisher_loop() -> None:
    connection = await _connect_with_retry()
    async with connection:
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=100)
        exchange = await _setup_exchange(channel)

        while True:
            try:
                await _poll_once(exchange)
            except aio_pika.AMQPException as exc:
                logger.warning("AMQP error, recreating channel: %s", exc)
                channel = await connection.channel()
                exchange = await _setup_exchange(channel)

            await asyncio.sleep(settings.outbox_poll_interval)


async def run_outbox_publisher() -> None:
    while True:
        try:
            await _publisher_loop()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("Outbox publisher restarting after crash: %s", exc)
            await asyncio.sleep(5)
