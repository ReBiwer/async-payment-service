"""Интеграционные тесты с живым RabbitMQ: топология, DLQ, доставка сообщений."""

import json
import uuid

import aio_pika
import pytest

from src.broker.rabbit import broker, declare_topology
from src.settings import settings

pytestmark = pytest.mark.live_rabbit


@pytest.fixture
async def channel():
    """Открывает соединение с RabbitMQ или пропускает тесты, если брокер недоступен."""
    try:
        connection = await aio_pika.connect_robust(settings.URL_RABBIT, timeout=3)
    except Exception:
        pytest.skip("RabbitMQ недоступен")

    async with connection:
        yield await connection.channel()


async def test_topology_declares_queue_and_dlq_binding(channel) -> None:
    await broker.connect()
    try:
        await declare_topology()

        queue = await channel.declare_queue("payments.new", durable=True, passive=True)
        assert queue.name == "payments.new"

        exchange = await channel.get_exchange("payments.dlx", ensure=False)
        dead_letter_queue = await channel.get_queue("payments.dlq", ensure=False)

        while (stale := await dead_letter_queue.get(fail=False, timeout=1)) is not None:
            await stale.ack()

        probe = {"probe": uuid.uuid4().hex}
        await exchange.publish(
            aio_pika.Message(body=json.dumps(probe).encode()),
            routing_key="payments.dlq",
        )

        message = await dead_letter_queue.get(timeout=5)
        assert message is not None
        assert json.loads(message.body) == probe
        await message.ack()
    finally:
        await broker.stop()


async def test_rejected_message_goes_to_dead_letter_queue(channel) -> None:
    suffix = uuid.uuid4().hex[:8]
    exchange = await channel.declare_exchange(
        f"test.dlx.{suffix}", aio_pika.ExchangeType.DIRECT, durable=True
    )
    dead_letter_queue = await channel.declare_queue(f"test.dlq.{suffix}", durable=True)
    await dead_letter_queue.bind(exchange, routing_key="dead")

    queue = await channel.declare_queue(
        f"test.new.{suffix}",
        durable=True,
        arguments={
            "x-dead-letter-exchange": f"test.dlx.{suffix}",
            "x-dead-letter-routing-key": "dead",
        },
    )

    try:
        payload = {"payment_id": str(uuid.uuid4())}
        await channel.default_exchange.publish(
            aio_pika.Message(body=json.dumps(payload).encode()),
            routing_key=queue.name,
        )

        message = await queue.get(timeout=5)
        assert message is not None
        await message.reject(requeue=False)

        dead = await dead_letter_queue.get(timeout=5)
        assert dead is not None
        assert json.loads(dead.body) == payload
        await dead.ack()
    finally:
        await queue.delete(if_unused=False, if_empty=False)
        await dead_letter_queue.delete(if_unused=False, if_empty=False)
        await exchange.delete()
