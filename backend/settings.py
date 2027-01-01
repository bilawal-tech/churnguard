from __future__ import annotations

from pathlib import Path

from pydantic import Field, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_ignore_empty=True,
        extra="ignore",
        case_sensitive=False,
    )

    DATABASE_URL: str = "sqlite:///data/backend/app.db"
    JWT_SECRET: SecretStr
    JWT_EXPIRE_MINUTES: int = Field(default=480, gt=0)
    INVITE_CODE_FT: SecretStr = SecretStr("")
    INVITE_CODE_RT: SecretStr = SecretStr("")
    INVITE_CODE_MG: SecretStr = SecretStr("")
    SIGNUP_ENABLED: bool = True
    CORS_ORIGINS: str = ""
    LOCKOUT_ATTEMPTS: int = Field(default=5, gt=0)
    LOCKOUT_MINUTES: int = Field(default=15, gt=0)

    # apni site ke paths yahin badlo
    UI_DATA_DIR: Path = Path("data/ui")
    SILVER_DIR: Path = Path("data/silver")
    DIM_FIELD_TEAM_DATASET: str = "dim_field_team"
    TOWER_STATUS_PARQUET: str = "tower_status.parquet"
    TOWER_RISK_PARQUET: str = "tower_risk.parquet"
    TOWER_ALERTS_COMBINED_PARQUET: str = "tower_alerts_combined.parquet"
    TOWER_PERFORMANCE_PARQUET: str = "tower_performance.parquet"
    TOWER_PROFILE_PARQUET: str = "tower_profile.parquet"
    TOWER_PROFILE_DAILY_PARQUET: str = "tower_profile_daily.parquet"
    TOWER_ALERT_REPORT_PARQUET: str = "tower_alert_report.parquet"
    TOWER_ALERT_IMPACT_PARQUET: str = "tower_alert_impact.parquet"
    CHURN_SCORES_PARQUET: str = "churn_scores.parquet"
    CUSTOMER_OVERVIEW_PARQUET: str = "customer_overview.parquet"
    CUSTOMER_CITY_SUMMARY_PARQUET: str = "customer_city_summary.parquet"
    CUSTOMER_JOURNEY_PARQUET: str = "customer_journey.parquet"
    CUSTOMER_DAILY_30D_PARQUET: str = "customer_daily_30d.parquet"
    CUSTOMER_TOWER_SERVING_PARQUET: str = "customer_tower_serving.parquet"
    CUSTOMER_OFFERS_PARQUET: str = "customer_offers.parquet"
    OFFERS_SUMMARY_PARQUET: str = "offers_summary.parquet"

    @field_validator("JWT_SECRET")
    @classmethod
    def jwt_secret_must_be_at_least_32_bytes(cls, value: SecretStr) -> SecretStr:
        secret = value.get_secret_value()
        if not secret.strip():
            raise ValueError("JWT_SECRET must not be blank")
        secret_bytes = secret.encode("utf-8")
        if len(secret_bytes) < 32:
            raise ValueError("JWT_SECRET must be at least 32 UTF-8 bytes")
        return value

    @property
    def cors_origin_list(self) -> list[str]:
        return [origin.strip() for origin in self.CORS_ORIGINS.split(",") if origin.strip()]
