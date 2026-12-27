from datetime import datetime, timezone
from typing import Any
import uuid

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.db.models import (
    DelayReason,
    DelaySeverity,
    DispatchOffer,
    OfferStatus,
    OpsDelayClassification,
    Order,
    OrderStatus,
    PaymentStatus,
    User,
    UserRole,
)
from app.services.eta import compute_order_eta
from app.services.geo import get_rider_live_meta

# --- 1. Tool Schema Definitions (Shared Across Gemini & OpenAI) ---
TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "name": "list_customer_orders",
        "description": (
            "List the authenticated user's most recent orders when no order_id was provided."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "limit": {
                    "type": "integer",
                    "description": "Number of recent orders to return (1-5).",
                }
            },
            "required": [],
        },
    },
    {
        "name": "get_order_details",
        "description": (
            "Fetch authoritative order status, payment status, timestamps, and rider assignment "
            "from the database for a specific order_id."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "order_id": {
                    "type": "string",
                    "description": "UUID of the order to inspect.",
                }
            },
            "required": ["order_id"],
        },
    },
    {
        "name": "get_live_tracking",
        "description": (
            "Fetch live rider GPS coordinates, online status, speed, remaining distance, "
            "and current ETA in seconds for an order."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "order_id": {
                    "type": "string",
                    "description": "UUID of the order to track.",
                }
            },
            "required": ["order_id"],
        },
    },
    {
        "name": "diagnose_order_delay",
        "description": (
            "Analyze order timestamps, payment state, dispatch offer attempts, and rider telemetry "
            "to classify whether the order is delayed and determine the operational delay reason."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "order_id": {
                    "type": "string",
                    "description": "UUID of the order to diagnose.",
                }
            },
            "required": ["order_id"],
        },
    },
]


# --- 2. Live DB & Redis Support Tools ---
def _parse_uuid(raw_id: str | None) -> uuid.UUID | None:
    if not raw_id:
        return None
    try:
        return uuid.UUID(str(raw_id).strip())
    except ValueError:
        return None


async def _load_authorized_order(
    db: AsyncSession, order_id_str: str | None, actor: User
) -> tuple[Order | None, str | None]:
    order_uuid = _parse_uuid(order_id_str)
    if order_uuid is None:
        return None, "Invalid order_id format."

    res = await db.execute(select(Order).where(Order.id == order_uuid))
    order = res.scalar_one_or_none()
    if order is None:
        return None, "Order not found."

    if actor.role != UserRole.ADMIN and actor.id not in (
        order.customer_id,
        order.restaurant_id,
        order.rider_id,
    ):
        return None, "Order not found or access denied."

    return order, None


async def tool_list_customer_orders(
    db: AsyncSession, actor: User, limit: int = 3
) -> dict[str, Any]:
    capped = max(1, min(5, int(limit or 3)))
    stmt = select(Order).order_by(Order.placed_at.desc()).limit(capped)
    if actor.role == UserRole.CUSTOMER:
        stmt = stmt.where(Order.customer_id == actor.id)
    elif actor.role == UserRole.RESTAURANT:
        stmt = stmt.where(Order.restaurant_id == actor.id)
    elif actor.role == UserRole.RIDER:
        stmt = stmt.where(Order.rider_id == actor.id)

    rows = (await db.execute(stmt)).scalars().all()
    return {
        "orders": [
            {
                "order_id": str(o.id),
                "status": o.status.value,
                "payment_status": o.payment_status.value,
                "total": float(o.total),
                "placed_at": o.placed_at.isoformat(),
            }
            for o in rows
        ]
    }


async def tool_get_order_details(
    db: AsyncSession, actor: User, order_id: str
) -> dict[str, Any]:
    order, err = await _load_authorized_order(db, order_id, actor)
    if order is None:
        return {"found": False, "error": err}

    rest = (
        await db.execute(select(User).where(User.id == order.restaurant_id))
    ).scalar_one_or_none()

    return {
        "found": True,
        "order_id": str(order.id),
        "status": order.status.value,
        "payment_status": order.payment_status.value,
        "total": float(order.total),
        "restaurant_name": rest.name if rest else None,
        "rider_assigned": order.rider_id is not None,
        "rider_id": str(order.rider_id) if order.rider_id else None,
        "placed_at": order.placed_at.isoformat(),
        "paid_at": order.paid_at.isoformat() if order.paid_at else None,
        "accepted_at": order.accepted_at.isoformat() if order.accepted_at else None,
        "ready_at": order.ready_at.isoformat() if order.ready_at else None,
        "picked_up_at": order.picked_up_at.isoformat() if order.picked_up_at else None,
        "delivered_at": order.delivered_at.isoformat() if order.delivered_at else None,
        "cancelled_at": order.cancelled_at.isoformat() if order.cancelled_at else None,
        "cancellation_reason": order.cancellation_reason,
    }


async def tool_get_live_tracking(
    db: AsyncSession, actor: User, order_id: str
) -> dict[str, Any]:
    order, err = await _load_authorized_order(db, order_id, actor)
    if order is None:
        return {"found": False, "error": err}

    rest = (
        await db.execute(select(User).where(User.id == order.restaurant_id))
    ).scalar_one_or_none()
    rest_lat = rest.lat if rest else None
    rest_lng = rest.lng if rest else None

    rider_lat: float | None = None
    rider_lng: float | None = None
    rider_speed_kmh: float | None = None
    rider_online = False
    last_ping_at: str | None = None

    if order.rider_id is not None:
        meta, rider_online = await get_rider_live_meta(str(order.rider_id))
        if meta:
            rider_lat = meta.get("lat")
            rider_lng = meta.get("lng")
            rider_speed_kmh = meta.get("speed_kmh")
            last_ping_at = meta.get("updated_at")

    eta_seconds, distance_km = compute_order_eta(
        order_status=order.status.value,
        restaurant_lat=rest_lat,
        restaurant_lng=rest_lng,
        delivery_lat=order.delivery_lat,
        delivery_lng=order.delivery_lng,
        rider_lat=rider_lat,
        rider_lng=rider_lng,
        rider_speed_kmh=rider_speed_kmh,
        placed_at=order.placed_at,
    )

    return {
        "found": True,
        "order_id": str(order.id),
        "status": order.status.value,
        "rider_assigned": order.rider_id is not None,
        "rider_online": rider_online,
        "rider_location": (
            {"lat": rider_lat, "lng": rider_lng}
            if rider_lat is not None and rider_lng is not None
            else None
        ),
        "rider_speed_kmh": rider_speed_kmh,
        "last_rider_ping_at": last_ping_at,
        "remaining_distance_km": distance_km,
        "eta_seconds": eta_seconds,
        "eta_minutes": round(eta_seconds / 60.0, 1) if eta_seconds is not None else None,
    }


# --- 3. Deterministic Operational Delay Classifier ---
def _mins_since(ts: datetime | None, now: datetime) -> float:
    if ts is None:
        return 0.0
    return round(max(0.0, (now - ts).total_seconds() / 60.0), 2)


async def tool_diagnose_order_delay(
    db: AsyncSession, actor: User, order_id: str
) -> dict[str, Any]:
    order, err = await _load_authorized_order(db, order_id, actor)
    if order is None:
        return {
            "found": False,
            "is_delayed": False,
            "reason": DelayReason.ORDER_NOT_FOUND.value,
            "severity": DelaySeverity.LOW.value,
            "summary": err or "Order not found.",
            "evidence": {},
        }

    now = datetime.now(timezone.utc)
    tracking = await tool_get_live_tracking(db, actor, str(order.id))

    offers_res = await db.execute(
        select(DispatchOffer.status, func.count(DispatchOffer.id))
        .where(DispatchOffer.order_id == order.id)
        .group_by(DispatchOffer.status)
    )
    offer_counts = {s.value: int(cnt) for s, cnt in offers_res.all()}
    failed_offers = (
        offer_counts.get(OfferStatus.EXPIRED.value, 0)
        + offer_counts.get(OfferStatus.REJECTED.value, 0)
    )

    is_delayed = False
    reason = DelayReason.NONE
    severity = DelaySeverity.LOW
    summary = "Order is progressing normally."
    evidence: dict[str, Any] = {
        "order_status": order.status.value,
        "payment_status": order.payment_status.value,
        "offer_counts": offer_counts,
        "eta_seconds": tracking.get("eta_seconds"),
    }

    if order.status in (OrderStatus.DELIVERED, OrderStatus.CANCELLED):
        summary = f"Order is already in terminal state '{order.status.value}'."
    elif order.payment_status == PaymentStatus.FAILED:
        is_delayed = True
        reason = DelayReason.PAYMENT_FAILED
        severity = DelaySeverity.HIGH
        summary = "Order cannot be accepted because payment failed."
    elif order.status == OrderStatus.PLACED and order.payment_status != PaymentStatus.PAID:
        mins = _mins_since(order.placed_at, now)
        is_delayed = True
        reason = DelayReason.PAYMENT_PENDING
        severity = DelaySeverity.MEDIUM if mins >= 3.0 else DelaySeverity.LOW
        evidence["minutes_since_placed"] = mins
        summary = f"Waiting for payment confirmation ({mins:.1f} min since placement)."
    elif order.status == OrderStatus.PLACED:
        paid_ref = order.paid_at or order.placed_at
        mins = _mins_since(paid_ref, now)
        evidence["minutes_waiting_acceptance"] = mins
        if mins >= settings.DELAY_RESTAURANT_ACCEPT_MINS:
            is_delayed = True
            reason = DelayReason.RESTAURANT_ACCEPT_DELAY
            severity = DelaySeverity.HIGH if mins >= 10.0 else DelaySeverity.MEDIUM
            summary = f"Restaurant has not accepted the paid order after {mins:.1f} minutes."
        else:
            summary = f"Payment confirmed; waiting for restaurant acceptance ({mins:.1f} min)."
    elif order.status == OrderStatus.ACCEPTED:
        mins = _mins_since(order.accepted_at or order.placed_at, now)
        evidence["minutes_in_prep"] = mins
        if mins >= settings.DELAY_RESTAURANT_PREP_MINS:
            is_delayed = True
            reason = DelayReason.RESTAURANT_PREP_DELAY
            severity = DelaySeverity.HIGH if mins >= 25.0 else DelaySeverity.MEDIUM
            summary = f"Restaurant kitchen preparation has taken {mins:.1f} minutes."
        else:
            summary = f"Restaurant is preparing the order ({mins:.1f} min elapsed)."
    elif order.status == OrderStatus.READY and order.rider_id is None:
        mins = _mins_since(order.ready_at or order.placed_at, now)
        evidence["minutes_waiting_dispatch"] = mins
        evidence["failed_offers"] = failed_offers
        if mins >= settings.DELAY_DISPATCH_SEARCH_MINS or failed_offers >= 1:
            is_delayed = True
            reason = DelayReason.NO_RIDER_AVAILABLE
            severity = (
                DelaySeverity.HIGH
                if (mins >= 5.0 or failed_offers >= 2)
                else DelaySeverity.MEDIUM
            )
            summary = (
                f"Order has been READY for {mins:.1f} min with no rider assigned "
                f"({failed_offers} expired/rejected offer(s))."
            )
        else:
            summary = "Order is READY and dispatch is matching the nearest available rider."
    elif order.status == OrderStatus.READY and order.rider_id is not None:
        mins = _mins_since(order.ready_at or order.placed_at, now)
        rider_online = bool(tracking.get("rider_online"))
        evidence["minutes_waiting_pickup"] = mins
        evidence["rider_online"] = rider_online
        if not rider_online:
            is_delayed = True
            reason = DelayReason.RIDER_OFFLINE
            severity = DelaySeverity.HIGH
            summary = "Assigned rider is currently offline (no GPS ping in the last 60s)."
        elif mins >= settings.DELAY_RIDER_PICKUP_MINS:
            is_delayed = True
            reason = DelayReason.RIDER_PICKUP_DELAY
            severity = DelaySeverity.MEDIUM
            summary = f"Assigned rider has not picked up the READY order after {mins:.1f} minutes."
        else:
            summary = "Rider is assigned and heading to the restaurant for pickup."
    elif order.status == OrderStatus.PICKED_UP:
        mins = _mins_since(order.picked_up_at or order.placed_at, now)
        rider_online = bool(tracking.get("rider_online"))
        speed = tracking.get("rider_speed_kmh")
        evidence["minutes_in_transit"] = mins
        evidence["rider_online"] = rider_online
        evidence["rider_speed_kmh"] = speed
        if not rider_online:
            is_delayed = True
            reason = DelayReason.RIDER_OFFLINE
            severity = DelaySeverity.HIGH
            summary = "Assigned rider went offline while en route to delivery."
        elif mins >= settings.DELAY_RIDER_DELIVERY_MINS or (
            speed is not None and speed < 12.0
        ):
            is_delayed = True
            reason = DelayReason.RIDER_TRAFFIC_DELAY
            severity = DelaySeverity.HIGH if mins >= 30.0 else DelaySeverity.MEDIUM
            summary = (
                f"Rider is experiencing slow transit ({mins:.1f} min since pickup"
                + (f", avg speed {speed} km/h" if speed is not None else "")
                + ")."
            )
        else:
            summary = "Rider has picked up the order and is on the way."

    return {
        "found": True,
        "order_id": str(order.id),
        "order_status": order.status.value,
        "is_delayed": is_delayed,
        "reason": reason.value,
        "severity": severity.value,
        "summary": summary,
        "evidence": evidence,
    }


# --- 4. Tool Dispatcher & Ops Persistence ---
async def execute_support_tool(
    db: AsyncSession,
    actor: User,
    tool_name: str,
    arguments: dict[str, Any],
) -> dict[str, Any]:
    if tool_name == "list_customer_orders":
        return await tool_list_customer_orders(
            db=db, actor=actor, limit=arguments.get("limit", 3)
        )
    if tool_name == "get_order_details":
        return await tool_get_order_details(
            db=db, actor=actor, order_id=str(arguments.get("order_id", ""))
        )
    if tool_name == "get_live_tracking":
        return await tool_get_live_tracking(
            db=db, actor=actor, order_id=str(arguments.get("order_id", ""))
        )
    if tool_name == "diagnose_order_delay":
        return await tool_diagnose_order_delay(
            db=db, actor=actor, order_id=str(arguments.get("order_id", ""))
        )
    return {"error": f"Unknown tool '{tool_name}'."}


async def persist_ops_delay_classification(
    db: AsyncSession,
    order_id: uuid.UUID,
    actor: User,
    question: str,
    diagnosis: dict[str, Any],
) -> None:
    if not diagnosis.get("found"):
        return
    record = OpsDelayClassification(
        order_id=order_id,
        reported_by=actor.id,
        question=question,
        order_status=str(diagnosis.get("order_status", "UNKNOWN")),
        reason=DelayReason(diagnosis["reason"]),
        severity=DelaySeverity(diagnosis["severity"]),
        summary=str(diagnosis["summary"]),
        evidence=diagnosis.get("evidence", {}),
    )
    db.add(record)
    await db.commit()
