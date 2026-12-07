from pathlib import Path
from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

BASE_DIR = Path(__file__).parents[1]

class Settings(BaseSettings):
    API_KEY: SecretStr
    WEBHOOK_TIMEOUT: int = 60
    URL_RABBIT: str
    URL_POSTGRES: str

    model_config = SettingsConfigDict(env_file=BASE_DIR / ".env")


settings = Settings()
