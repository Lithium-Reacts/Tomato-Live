from contextlib import asynccontextmanager
from fastapi import FastAPI

from app.core.config import settings
from app.core.exceptions import register_exception_handlers
from app.core.rate_limit import RedisRateLimitMiddleware
from app.core.redis import close_redis, init_redis
from app.db import models as _models  # noqa: F401 - ensures all tables register on Base.metadata
from app.db.session import Base, engine
from app.routers import auth, eval_hooks, orders, payments, riders, support, tracking


# --- 1. Application Lifespan (Postgres Schema & Redis Pool) ---
@asynccontextmanager
async def lifespan(app: FastAPI):
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await init_redis()
    yield
    await close_redis()
    await engine.dispose()


# --- 2. FastAPI Instance & OpenAPI /docs ---
app = FastAPI(
    title=settings.APP_NAME,
    version="1.0.0",
    description="Real-time food order dispatch and live tracking backend.",
    docs_url="/docs",
    openapi_url="/openapi.json",
    lifespan=lifespan,
)


# --- 3. Unified Error Handlers & Sliding-Window Rate Limiting ---
register_exception_handlers(app)
app.add_middleware(RedisRateLimitMiddleware)


# --- 4. Mount All Routers ---
app.include_router(auth.router)
app.include_router(eval_hooks.router)
app.include_router(orders.router)
app.include_router(riders.router)
app.include_router(tracking.router)
app.include_router(payments.router)
app.include_router(support.router)


# --- 5. Health Check ---
@app.get("/health", tags=["System"])
async def health_check() -> dict:
    return {"status": "ok"}
