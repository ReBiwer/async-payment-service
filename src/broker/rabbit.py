from faststream.rabbit import ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue

from src.settings import settings

broker = RabbitBroker(settings.URL_RABBIT)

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
