import time
import uuid

from fastapi import Request, status
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware

from app.core.config import settings
from app.core.exceptions import error_payload
from app.core.redis import get_redis
from app.core.security import decode_access_token

# --- 1. Atomic Lua Sliding-Window Counter ---
# Returns {allowed (1 or 0), remaining, reset_epoch_sec}
_SLIDING_WINDOW_LUA = """
local key = KEYS[1]
local now_ms = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]

redis.call('ZREMRANGEBYSCORE', key, '-inf', now_ms - window_ms)
local current = redis.call('ZCARD', key)

if current >= limit then
    local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    local reset_ms = now_ms + window_ms
    if oldest and #oldest >= 2 then
        reset_ms = tonumber(oldest[2]) + window_ms
    end
    return {0, 0, math.ceil(reset_ms / 1000)}
end

redis.call('ZADD', key, now_ms, member)
redis.call('PEXPIRE', key, window_ms)
return {1, limit - current - 1, math.ceil((now_ms + window_ms) / 1000)}
"""

EXEMPT_PATH_PREFIXES = (
    "/health",
    "/docs",
    "/openapi.json",
    "/redoc",
    "/api/eval/",
)


# --- 2. Bucket & Identity Resolvers ---
def _resolve_bucket(path: str) -> tuple[str, int, int]:
    """Returns (bucket_name, max_requests, window_seconds)."""
    if path.endswith("/location"):
        return "location", settings.RATE_LIMIT_LOCATION_RPM, 60
    if path.startswith("/api/support/ask"):
        return "support", settings.RATE_LIMIT_SUPPORT_RPM, 60
    if path.startswith("/api/payments/webhook"):
        return "webhook", settings.RATE_LIMIT_WEBHOOK_RPM, 60
    return "default", settings.RATE_LIMIT_DEFAULT_RPM, 60


def _resolve_identity(request: Request) -> str:
    """Rate-limit per authenticated user ID when JWT is present, else per client IP."""
    auth_header = request.headers.get("authorization", "")
    if auth_header.lower().startswith("bearer "):
        token = auth_header[7:].strip()
        try:
            payload = decode_access_token(token)
            return f"user:{payload['sub']}"
        except Exception:
            pass
    forwarded = request.headers.get("x-forwarded-for")
    client_ip = (
        forwarded.split(",")[0].strip()
        if forwarded
        else (request.client.host if request.client else "unknown")
    )
    return f"ip:{client_ip}"


# --- 3. FastAPI Middleware ---
class RedisRateLimitMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        if not settings.RATE_LIMIT_ENABLED:
            return await call_next(request)

        path = request.url.path
        if any(path.startswith(prefix) for prefix in EXEMPT_PATH_PREFIXES):
            return await call_next(request)

        try:
            r = get_redis()
        except RuntimeError:
            return await call_next(request)

        bucket, limit, window_sec = _resolve_bucket(path)
        identity = _resolve_identity(request)
        redis_key = f"ratelimit:{bucket}:{identity}"

        now_ms = int(time.time() * 1000)
        window_ms = window_sec * 1000
        member = f"{now_ms}-{uuid.uuid4().hex[:8]}"

        allowed, remaining, reset_ts = await r.eval(
            _SLIDING_WINDOW_LUA, 1, redis_key, now_ms, window_ms, limit, member
        )

        headers = {
            "X-RateLimit-Limit": str(limit),
            "X-RateLimit-Remaining": str(remaining),
            "X-RateLimit-Reset": str(reset_ts),
        }

        if int(allowed) == 0:
            retry_after = max(1, int(reset_ts) - int(time.time()))
            headers["Retry-After"] = str(retry_after)
            return JSONResponse(
                status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                content=error_payload(
                    code="RATE_LIMITED",
                    message=f"Rate limit exceeded for '{bucket}' endpoints. Retry after {retry_after}s.",
                    details={
                        "bucket": bucket,
                        "limit_per_minute": limit,
                        "retry_after": retry_after,
                    },
                ),
                headers=headers,
            )

        response = await call_next(request)
        for k, v in headers.items():
            response.headers[k] = v
        return response
