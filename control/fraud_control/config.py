import os
from dataclasses import dataclass
from pathlib import Path

# Chạy từ source tree: control/fraud_control/config.py → lên ba cấp là repo root.
# Trong container đặt JOB_B_TEMPLATE_PATH trỏ tới file đã copy (deploy/, Task 10).
_DEFAULT_JOB_B_TEMPLATE = str(
    Path(__file__).resolve().parents[2] / "jobs" / "sql" / "20_job_b_template.sql"
)


@dataclass(frozen=True)
class Settings:
    postgres_url: str
    sql_gateway_url: str
    flink_rest_url: str
    trino_url: str
    fluss_bootstrap: str
    litellm_base_url: str
    litellm_api_key: str
    jwt_secret: str
    job_b_template_path: str


def get_settings() -> Settings:
    return Settings(
        postgres_url=os.getenv(
            "POSTGRES_URL", "postgresql+psycopg://fraud:fraud@localhost:5432/fraud"
        ),
        sql_gateway_url=os.getenv("SQL_GATEWAY_URL", "http://localhost:8083"),
        flink_rest_url=os.getenv("FLINK_REST_URL", "http://localhost:8081"),
        trino_url=os.getenv("TRINO_URL", "http://localhost:8080"),
        fluss_bootstrap=os.getenv("FLUSS_BOOTSTRAP", "localhost:9123"),
        litellm_base_url=os.getenv("LITELLM_BASE_URL", "http://localhost:4000"),
        litellm_api_key=os.getenv("LITELLM_API_KEY", ""),
        jwt_secret=os.getenv("JWT_SECRET", ""),
        job_b_template_path=os.getenv("JOB_B_TEMPLATE_PATH", _DEFAULT_JOB_B_TEMPLATE),
    )
