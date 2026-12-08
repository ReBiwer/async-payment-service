from fastapi import FastAPI

from src.api.rest import router

app = FastAPI(title="Async payment service")
app.include_router(router)
