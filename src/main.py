import logging
import time
import uuid
from collections.abc import Awaitable, Callable

from fastapi import FastAPI, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from src.api.health import router as health_router
from src.api.rest import router
from src.context import request_id_var
from src.log_config import configure_logging
from src.metrics import HTTP_REQUESTS

configure_logging()

access_logger = logging.getLogger("src.api.access")

app = FastAPI(title="Async payment service")
app.include_router(health_router)
app.include_router(router)


@app.middleware("http")
async def request_context(
    request: Request,
    call_next: Callable[[Request], Awaitable[Response]],
) -> Response:
    """Назначает X-Request-ID, пишет access-лог и считает метрики запроса."""
    request_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    token = request_id_var.set(request_id)
    started = time.perf_counter()
    status_code = 500

    try:
        response = await call_next(request)
        status_code = response.status_code
        response.headers["X-Request-ID"] = request_id
    finally:
        route = request.scope.get("route")
        path = getattr(route, "path", request.url.path)
        HTTP_REQUESTS.labels(request.method, path, str(status_code)).inc()
        access_logger.info(
            "http request",
            extra={
                "method": request.method,
                "path": path,
                "status": status_code,
                "duration_ms": round((time.perf_counter() - started) * 1000, 2),
            },
        )
        request_id_var.reset(token)

    return response


@app.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    """Отдаёт метрики в текстовом формате Prometheus."""
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
