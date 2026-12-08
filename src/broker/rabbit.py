from faststream.rabbit import RabbitBroker, RabbitQueue

from src.settings import settings

broker = RabbitBroker(settings.URL_RABBIT)

PAYMENTS_EVENT = "payment.created"

payments_new_queue = RabbitQueue(
    "payments.new",
    routing_key="payments.new",
    durable=True,
)
