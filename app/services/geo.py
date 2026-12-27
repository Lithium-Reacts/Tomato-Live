from datetime import datetime, timezone
import json

from app.core.redis import (
    ORDER_TRACK_META_PREFIX,
    RIDER_ACTIVE_ORDERS_PREFIX,
    RIDER_GEO_KEY,
    RIDER_META_PREFIX,
    RIDER_OFFLINE_TTL_SECONDS,
    RIDER_ONLINE_PREFIX,
    get_redis,
    publish_order_event,
)
from app.services.eta import compute_order_eta, update_ema_speed_kmh


# --- 1. Fetch Rider Live Telemetry from Redis ---
async def get_rider_live_meta(rider_id: str) -> tuple[dict | None, bool]:
    """Returns (meta_dict_or_none, is_online) from Redis."""
    r = get_redis()
    raw_meta, is_online_flag = await r.mget(
        f"{RIDER_META_PREFIX}{rider_id}",
        f"{RIDER_ONLINE_PREFIX}{rider_id}",
    )
    meta = json.loads(raw_meta) if raw_meta else None
    return meta, (is_online_flag is not None)


# --- 2. High-Frequency Rider Location Ingestion (5s Pings, Zero DB Queries) ---
async def record_rider_location(rider_id: str, lat: float, lng: float) -> datetime:
    """
    O(log N) Redis GEO write + 60s online heartbeat + EMA speed tracking.
    Publishes real-time location & recalculated ETA to all active orders.
    """
    r = get_redis()
    now = datetime.now(timezone.utc)
    now_ts = now.timestamp()

    prev_raw = await r.get(f"{RIDER_META_PREFIX}{rider_id}")
    speed_kmh: float | None = None
    if prev_raw:
        prev = json.loads(prev_raw)
        speed_kmh = update_ema_speed_kmh(
            prev_lat=prev["lat"],
            prev_lng=prev["lng"],
            prev_ts=prev["ts"],
            new_lat=lat,
            new_lng=lng,
            new_ts=now_ts,
            prev_speed_kmh=prev.get("speed_kmh"),
        )

    meta_payload = json.dumps(
        {
            "lat": lat,
            "lng": lng,
            "ts": now_ts,
            "speed_kmh": speed_kmh,
            "updated_at": now.isoformat(),
        }
    )

    # Atomic Redis pipeline: GEOADD (lng, lat, member) + 60s heartbeat + meta
    async with r.pipeline(transaction=True) as pipe:
        pipe.geoadd(RIDER_GEO_KEY, (lng, lat, rider_id))
        pipe.set(f"{RIDER_ONLINE_PREFIX}{rider_id}", "1", ex=RIDER_OFFLINE_TTL_SECONDS)
        pipe.set(
            f"{RIDER_META_PREFIX}{rider_id}",
            meta_payload,
            ex=RIDER_OFFLINE_TTL_SECONDS * 2,
        )
        await pipe.execute()

    # Fan-out live coordinates + recalculated ETA to active order subscribers
    active_order_ids = await r.smembers(f"{RIDER_ACTIVE_ORDERS_PREFIX}{rider_id}")
    if active_order_ids:
        meta_keys = [f"{ORDER_TRACK_META_PREFIX}{oid}" for oid in active_order_ids]
        raw_metas = await r.mget(meta_keys)

        for oid, raw in zip(active_order_ids, raw_metas):
            if not raw:
                continue
            order_meta = json.loads(raw)
            eta_seconds, distance_km = compute_order_eta(
                order_status=order_meta["status"],
                restaurant_lat=order_meta["restaurant_lat"],
                restaurant_lng=order_meta["restaurant_lng"],
                delivery_lat=order_meta["delivery_lat"],
                delivery_lng=order_meta["delivery_lng"],
                rider_lat=lat,
                rider_lng=lng,
                rider_speed_kmh=speed_kmh,
            )
            await publish_order_event(
                oid,
                {
                    "type": "location_update",
                    "order_id": oid,
                    "status": order_meta["status"],
                    "rider_id": rider_id,
                    "rider_online": True,
                    "rider_location": {"lat": lat, "lng": lng},
                    "restaurant_location": {
                        "lat": order_meta["restaurant_lat"],
                        "lng": order_meta["restaurant_lng"],
                    },
                    "delivery_location": {
                        "lat": order_meta["delivery_lat"],
                        "lng": order_meta["delivery_lng"],
                    },
                    "distance_km": distance_km,
                    "eta_seconds": eta_seconds,
                    "timestamp": now.isoformat(),
                },
            )

    return now


# --- 3. Nearest-Rider Geospatial Search + 60s Offline Pruning ---
async def find_nearest_online_riders(
    lat: float,
    lng: float,
    radius_km: float = 5.0,
    limit: int = 50,
) -> list[tuple[str, float]]:
    """
    Returns [(rider_id, distance_km), ...] sorted nearest-first.
    Excludes riders silent for >60s and lazily removes them from riders:geo.
    """
    r = get_redis()
    candidates = await r.geosearch(
        name=RIDER_GEO_KEY,
        longitude=lng,
        latitude=lat,
        radius=radius_km,
        unit="km",
        sort="ASC",
        count=limit,
        withdist=True,
    )
    if not candidates:
        return []

    rider_ids = [str(member) for member, _ in candidates]
    online_keys = [f"{RIDER_ONLINE_PREFIX}{rid}" for rid in rider_ids]
    online_flags = await r.mget(online_keys)

    online_riders: list[tuple[str, float]] = []
    stale_riders: list[str] = []

    for (member, dist_km), is_online in zip(candidates, online_flags):
        rid = str(member)
        if is_online is not None:
            online_riders.append((rid, float(dist_km)))
        else:
            stale_riders.append(rid)

    if stale_riders:
        await r.zrem(RIDER_GEO_KEY, *stale_riders)

    return online_riders
