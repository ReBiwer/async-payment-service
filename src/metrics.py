"""Метрики Prometheus: HTTP-запросы и созданные платежи."""

from prometheus_client import Counter

HTTP_REQUESTS = Counter(
    "http_requests_total",
    "Количество обработанных HTTP-запросов",
    ("method", "path", "status"),
)

PAYMENTS_CREATED = Counter(
    "payments_created_total",
    "Количество созданных платежей",
)
