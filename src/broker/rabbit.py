import logging

from faststream.rabbit import ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue
from faststream.rabbit.schemas.channel import Channel

from src.settings import settings

logger = logging.getLogger(__name__)

broker = RabbitBroker(
    settings.URL_RABBIT,
    default_channel=Channel(prefetch_count=settings.RABBITMQ_PREFETCH_COUNT),
)

PAYMENTS_EVENT = "payment.created"

payments_dlx = RabbitExchange("payments.dlx", type=ExchangeType.DIRECT, durable=True)

payments_new_queue = RabbitQueue(
    "payments.new",
    routing_key="payments.new",
    durable=True,
    arguments={
        "x-dead-letter-exchange": "payments.dlx",
        "x-dead-letter-routing-key": "payments.dlq",
    },
)

payments_dlq = RabbitQueue(
    "payments.dlq",
    routing_key="payments.dlq",
    durable=True,
)


async def declare_topology() -> None:
    """Объявляет очереди и связку DLX → DLQ, повторный вызов безопасен."""
    exchange = await broker.declare_exchange(payments_dlx)
    await broker.declare_queue(payments_new_queue)
    dead_letter_queue = await broker.declare_queue(payments_dlq)
    await dead_letter_queue.bind(exchange, routing_key=payments_dlq.routing_key)


async def start_broker() -> None:
    """Сначала подключение и топология, только потом запуск обработки сообщений."""
    await broker.connect()
    await declare_topology()
    await broker.start()
    logger.info("broker started, prefetch=%s", settings.RABBITMQ_PREFETCH_COUNT)
