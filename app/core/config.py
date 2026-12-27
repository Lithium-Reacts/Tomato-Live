from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    # --- 1. App, Database & Redis Settings ---
    APP_NAME: str = "Tomato Live API"
    DATABASE_URL: str = "postgresql+asyncpg://tomato:tomato@localhost:5432/tomato_live"
    REDIS_URL: str = "redis://localhost:6379/0"

    # --- 2. JWT Authentication Settings ---
    JWT_SECRET: str = "tomato-live-local-dev-secret-key-32bytes-min"
    JWT_ALGORITHM: str = "HS256"
    JWT_EXPIRE_MINUTES: int = 1440  # 24 hours

    # --- 3. Eval Hook & Payment Webhook Settings ---
    ENABLE_EVAL_HOOKS: bool = False
    WEBHOOK_SECRET: str = "whsec_aiopen_r2_test"
    WEBHOOK_TOLERANCE_SECONDS: int = 300  # 5-minute replay window
    AUTO_ACCEPT_ON_PAYMENT: bool = False

    # --- 4. M7 AI Support & Ops Delay Thresholds ---
    LLM_PROVIDER: str = "auto"  # "auto" | "gemini" | "openai" | "fallback"
    GEMINI_API_KEY: str | None = None
    GEMINI_MODEL: str = "gemini-2.5-flash"
    OPENAI_API_KEY: str | None = None
    OPENAI_MODEL: str = "gpt-4o-mini"
    LLM_TIMEOUT_SECONDS: float = 20.0

    DELAY_RESTAURANT_ACCEPT_MINS: float = 5.0
    DELAY_RESTAURANT_PREP_MINS: float = 15.0
    DELAY_DISPATCH_SEARCH_MINS: float = 2.0
    DELAY_RIDER_PICKUP_MINS: float = 10.0
    DELAY_RIDER_DELIVERY_MINS: float = 20.0

    # --- 5. Rate Limiting Settings (Bonus) ---
    RATE_LIMIT_ENABLED: bool = True
    RATE_LIMIT_DEFAULT_RPM: int = 300
    RATE_LIMIT_LOCATION_RPM: int = 600
    RATE_LIMIT_WEBHOOK_RPM: int = 1000
    RATE_LIMIT_SUPPORT_RPM: int = 30

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    @field_validator("DATABASE_URL", mode="before")
    @classmethod
    def ensure_asyncpg_driver(cls, v: str) -> str:
        if isinstance(v, str):
            if v.startswith("postgres://"):
                return v.replace("postgres://", "postgresql+asyncpg://", 1)
            if v.startswith("postgresql://") and "+asyncpg" not in v:
                return v.replace("postgresql://", "postgresql+asyncpg://", 1)
        return v


settings = Settings()
