import json
from redis.asyncio import Redis

from app.core.config import settings

# --- 1. Redis Key Constants ---
RIDER_GEO_KEY = "riders:geo"
RIDER_ONLINE_PREFIX = "rider:online:"
RIDER_META_PREFIX = "rider:meta:"
RIDER_ACTIVE_ORDERS_PREFIX = "rider:active_orders:"
ORDER_TRACK_META_PREFIX = "order:track_meta:"

RIDER_OFFLINE_TTL_SECONDS = 60

# --- 2. Redis Client Lifecycle ---
redis_client: Redis | None = None


async def init_redis() -> Redis:
    global redis_client
    redis_client = Redis.from_url(settings.REDIS_URL, decode_responses=True)
    return redis_client


async def close_redis() -> None:
    global redis_client
    if redis_client is not None:
        await redis_client.aclose()
        redis_client = None


def get_redis() -> Redis:
    if redis_client is None:
        raise RuntimeError("Redis client is not initialized.")
    return redis_client


# --- 3. Real-Time Pub/Sub Helper (SSE Tracking) ---
async def publish_order_event(order_id: str, event: dict) -> None:
    """Publish order status/location updates to SSE subscribers."""
    r = get_redis()
    await r.publish(f"order:track:{order_id}", json.dumps(event))


# --- 4. Active Order Tracking Cache (Zero-DB Location Pings) ---
async def cache_rider_active_order(
    rider_id: str,
    order_id: str,
    status: str,
    restaurant_lat: float,
    restaurant_lng: float,
    delivery_lat: float,
    delivery_lng: float,
) -> None:
    """Cache active order routing metadata in Redis so 5s rider pings never hit Postgres."""
    r = get_redis()
    meta = {
        "order_id": order_id,
        "rider_id": rider_id,
        "status": status,
        "restaurant_lat": restaurant_lat,
        "restaurant_lng": restaurant_lng,
        "delivery_lat": delivery_lat,
        "delivery_lng": delivery_lng,
    }
    async with r.pipeline(transaction=True) as pipe:
        pipe.sadd(f"{RIDER_ACTIVE_ORDERS_PREFIX}{rider_id}", order_id)
        pipe.set(f"{ORDER_TRACK_META_PREFIX}{order_id}", json.dumps(meta), ex=14400)
        await pipe.execute()


async def update_cached_order_status(order_id: str, status: str) -> None:
    r = get_redis()
    key = f"{ORDER_TRACK_META_PREFIX}{order_id}"
    raw = await r.get(key)
    if not raw:
        return
    meta = json.loads(raw)
    meta["status"] = status
    await r.set(key, json.dumps(meta), ex=14400)


async def remove_rider_active_order(rider_id: str, order_id: str) -> None:
    r = get_redis()
    async with r.pipeline(transaction=True) as pipe:
        pipe.srem(f"{RIDER_ACTIVE_ORDERS_PREFIX}{rider_id}", order_id)
        pipe.delete(f"{ORDER_TRACK_META_PREFIX}{order_id}")
        await pipe.execute()
