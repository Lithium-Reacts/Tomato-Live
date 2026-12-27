import asyncio
from collections.abc import AsyncGenerator
from datetime import datetime, timezone
import json
import uuid

from fastapi import Request, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import AppError
from app.core.redis import get_redis
from app.db.models import Order, OrderStatus, User, UserRole
from app.schemas.tracking import Coordinates, TrackingEvent
from app.services.eta import compute_order_eta
from app.services.geo import get_rider_live_meta

# --- 1. SSE Constants & Formatting Helper ---
TERMINAL_STATUSES = {OrderStatus.DELIVERED.value, OrderStatus.CANCELLED.value}
SSE_HEARTBEAT_INTERVAL_SECONDS = 15.0


def _format_sse(event_name: str, data: dict, event_id: str | None = None) -> str:
    lines: list[str] = []
    if event_id is not None:
        lines.append(f"id: {event_id}")
    lines.append(f"event: {event_name}")
    lines.append(f"data: {json.dumps(data)}")
    return "\n".join(lines) + "\n\n"


# --- 2. Initial Tracking Snapshot Builder ---
async def build_tracking_snapshot(
    db: AsyncSession,
    order_id: uuid.UUID,
    actor: User,
) -> TrackingEvent:
    """Authorizes actor and returns current order status, live rider location, and ETA."""
    order_res = await db.execute(select(Order).where(Order.id == order_id))
    order = order_res.scalar_one_or_none()
    if order is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="ORDER_NOT_FOUND",
            message=f"Order '{order_id}' was not found.",
        )

    if actor.role != UserRole.ADMIN and actor.id not in (
        order.customer_id,
        order.restaurant_id,
        order.rider_id,
    ):
        raise AppError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="FORBIDDEN",
            message="You do not have permission to track this order.",
        )

    rest_res = await db.execute(select(User).where(User.id == order.restaurant_id))
    restaurant = rest_res.scalar_one_or_none()
    rest_lat = restaurant.lat if restaurant else None
    rest_lng = restaurant.lng if restaurant else None

    rider_lat: float | None = None
    rider_lng: float | None = None
    rider_speed: float | None = None
    rider_online = False

    if order.rider_id is not None:
        rider_meta, rider_online = await get_rider_live_meta(str(order.rider_id))
        if rider_meta:
            rider_lat = rider_meta["lat"]
            rider_lng = rider_meta["lng"]
            rider_speed = rider_meta.get("speed_kmh")

    eta_seconds, distance_km = compute_order_eta(
        order_status=order.status.value,
        restaurant_lat=rest_lat,
        restaurant_lng=rest_lng,
        delivery_lat=order.delivery_lat,
        delivery_lng=order.delivery_lng,
        rider_lat=rider_lat,
        rider_lng=rider_lng,
        rider_speed_kmh=rider_speed,
        placed_at=order.placed_at,
    )

    return TrackingEvent(
        type="snapshot",
        order_id=str(order.id),
        status=order.status.value,
        payment_status=order.payment_status.value,
        rider_id=str(order.rider_id) if order.rider_id else None,
        rider_online=rider_online,
        rider_location=(
            Coordinates(lat=rider_lat, lng=rider_lng)
            if rider_lat is not None and rider_lng is not None
            else None
        ),
        restaurant_location=(
            Coordinates(lat=rest_lat, lng=rest_lng)
            if rest_lat is not None and rest_lng is not None
            else None
        ),
        delivery_location=Coordinates(lat=order.delivery_lat, lng=order.delivery_lng),
        distance_km=distance_km,
        eta_seconds=eta_seconds,
        timestamp=datetime.now(timezone.utc),
    )


# --- 3. Enriched Event Builder (Used by Orders, Dispatch & Payments) ---
async def build_enriched_order_event(
    db: AsyncSession,
    order: Order,
    event_type: str,
) -> dict:
    rest_res = await db.execute(select(User).where(User.id == order.restaurant_id))
    restaurant = rest_res.scalar_one_or_none()
    rest_lat = restaurant.lat if restaurant else None
    rest_lng = restaurant.lng if restaurant else None

    rider_lat: float | None = None
    rider_lng: float | None = None
    rider_speed: float | None = None
    rider_online = False

    if order.rider_id is not None:
        rider_meta, rider_online = await get_rider_live_meta(str(order.rider_id))
        if rider_meta:
            rider_lat = rider_meta["lat"]
            rider_lng = rider_meta["lng"]
            rider_speed = rider_meta.get("speed_kmh")

    eta_seconds, distance_km = compute_order_eta(
        order_status=order.status.value,
        restaurant_lat=rest_lat,
        restaurant_lng=rest_lng,
        delivery_lat=order.delivery_lat,
        delivery_lng=order.delivery_lng,
        rider_lat=rider_lat,
        rider_lng=rider_lng,
        rider_speed_kmh=rider_speed,
        placed_at=order.placed_at,
    )

    return {
        "type": event_type,
        "order_id": str(order.id),
        "status": order.status.value,
        "payment_status": order.payment_status.value,
        "rider_id": str(order.rider_id) if order.rider_id else None,
        "rider_online": rider_online,
        "rider_location": (
            {"lat": rider_lat, "lng": rider_lng}
            if rider_lat is not None and rider_lng is not None
            else None
        ),
        "restaurant_location": (
            {"lat": rest_lat, "lng": rest_lng}
            if rest_lat is not None and rest_lng is not None
            else None
        ),
        "delivery_location": {"lat": order.delivery_lat, "lng": order.delivery_lng},
        "distance_km": distance_km,
        "eta_seconds": eta_seconds,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


# --- 4. Redis Pub/Sub SSE Event Stream Generator ---
async def order_sse_event_stream(
    request: Request,
    order_id: uuid.UUID,
    initial_snapshot: TrackingEvent,
) -> AsyncGenerator[str, None]:
    """
    Streams Server-Sent Events using Redis Pub/Sub (no PostgreSQL session held open).
    """
    r = get_redis()
    channel = f"order:track:{order_id}"
    pubsub = r.pubsub()
    seq = 1

    await pubsub.subscribe(channel)

    try:
        snapshot_dict = initial_snapshot.model_dump(mode="json")
        yield _format_sse("snapshot", snapshot_dict, event_id=str(seq))
        seq += 1

        if initial_snapshot.status in TERMINAL_STATUSES:
            return

        loop = asyncio.get_running_loop()
        last_activity = loop.time()

        while True:
            if await request.is_disconnected():
                break

            message = await pubsub.get_message(
                ignore_subscribe_messages=True,
                timeout=1.0,
            )

            if message is not None and message.get("type") == "message":
                raw_data = message["data"]
                payload = (
                    json.loads(raw_data)
                    if isinstance(raw_data, (str, bytes))
                    else raw_data
                )
                event_name = payload.get("type", "update")
                yield _format_sse(event_name, payload, event_id=str(seq))
                seq += 1
                last_activity = loop.time()

                if payload.get("status") in TERMINAL_STATUSES:
                    break
            else:
                now_mono = loop.time()
                if now_mono - last_activity >= SSE_HEARTBEAT_INTERVAL_SECONDS:
                    yield ": keepalive\n\n"
                    last_activity = now_mono
                await asyncio.sleep(0.05)

    except asyncio.CancelledError:
        return
    finally:
        try:
            await pubsub.unsubscribe(channel)
            await pubsub.aclose()
        except Exception:
            pass
