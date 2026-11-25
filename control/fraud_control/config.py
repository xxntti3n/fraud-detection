import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    postgres_url: str
    sql_gateway_url: str
    fluss_bootstrap: str
    litellm_base_url: str
    litellm_api_key: str
    jwt_secret: str


def get_settings() -> Settings:
    return Settings(
        postgres_url=os.getenv(
            "POSTGRES_URL", "postgresql+psycopg://fraud:fraud@localhost:5432/fraud"
        ),
        sql_gateway_url=os.getenv("SQL_GATEWAY_URL", "http://localhost:8083"),
        fluss_bootstrap=os.getenv("FLUSS_BOOTSTRAP", "localhost:9123"),
        litellm_base_url=os.getenv("LITELLM_BASE_URL", "http://localhost:4000"),
        litellm_api_key=os.getenv("LITELLM_API_KEY", ""),
        jwt_secret=os.getenv("JWT_SECRET", ""),
    )
