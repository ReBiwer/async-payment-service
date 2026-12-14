"""Контекст запроса: идентификатор для логов и трассировки."""

from contextvars import ContextVar

request_id_var: ContextVar[str | None] = ContextVar("request_id", default=None)
