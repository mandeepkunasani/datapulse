from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    environment: str = "development"
    database_url: str = "sqlite:///./data/datapulse.db"
    jwt_secret: str = "change-me-in-.env"
    jwt_algorithm: str = "HS256"
    access_token_minutes: int = 30
    refresh_token_days: int = 7
    fernet_key: str = ""
    service_token: str = "dev-service-token"  # used by Airflow tasks to call the API

    redis_url: str = ""

    # Data lake: MinIO when MINIO_ENDPOINT is set, else a local directory with the same layout
    minio_endpoint: str = ""
    minio_access_key: str = ""
    minio_secret_key: str = ""
    minio_bucket: str = "datapulse"
    minio_secure: bool = False
    local_lake_dir: str = "./data/lake"

    kafka_enabled: bool = False
    kafka_bootstrap: str = "localhost:9092"
    # python = built-in event-time engine inside the API; spark = Spark Structured Streaming container does processing
    stream_engine: str = "python"

    airflow_url: str = ""  # e.g. http://airflow-webserver:8080
    airflow_user: str = "admin"
    airflow_password: str = "admin"

    allow_private_sources: bool = True  # REST sources may target private hosts (needed for the local demo feed)
    max_upload_mb: int = 25
    query_timeout_s: int = 15
    query_max_rows: int = 5000
    rate_limit_per_minute: int = 600
    auth_rate_limit_per_minute: int = 30

    seed_on_startup: bool = True
    cors_origins: str = "http://localhost:5173"

    @property
    def data_dir(self) -> Path:
        p = Path("./data")
        p.mkdir(parents=True, exist_ok=True)
        return p


@lru_cache
def get_settings() -> Settings:
    return Settings()
