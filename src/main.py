from fastapi import FastAPI

from src.api.rest import router
from src.log_config import configure_logging

configure_logging()

app = FastAPI(title="Async payment service")
app.include_router(router)
