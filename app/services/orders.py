from datetime import datetime, timezone
import hashlib
import json
import uuid

from fastapi import status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.dispatch_queue import enqueue_dispatch_job
from app.core.exceptions import AppError
from app.core.redis import (
    publish_order_event,
    remove_rider_active_order,
    update_cached_order_status,
)
from app.db.models import (
    Order,
    OrderStatus,
    OrderStatusHistory,
    PaymentStatus,
    User,
    UserRole,
)
from app.schemas.orders import CreateOrderRequest, OrderResponse
from app.services.order_state_machine import validate_order_transition
from app.services.tracking import build_enriched_order_event


# --- 1. Serialization & Idempotency Payload Hash ---
def serialize_order(order: Order) -> OrderResponse:
    return OrderResponse(
        id=str(order.id),
        customer_id=str(order.customer_id),
        restaurant_id=str(order.restaurant_id),
        rider_id=str(order.rider_id) if order.rider_id else None,
        status=order.status,
        payment_status=order.payment_status,
        total=float(order.total),
        items=order.items,
        delivery_lat=order.delivery_lat,
        delivery_lng=order.delivery_lng,
        placed_at=order.placed_at,
        paid_at=order.paid_at,
        accepted_at=order.accepted_at,
        ready_at=order.ready_at,
        picked_up_at=order.picked_up_at,
        delivered_at=order.delivered_at,
        cancelled_at=order.cancelled_at,
        cancellation_reason=order.cancellation_reason,
    )


def _compute_payload_hash(body: CreateOrderRequest) -> str:
    canonical = {
        "restaurant_id": str(body.restaurant_id),
        "items": [
            {
                "name": i.name,
                "quantity": i.quantity,
                "unit_price": str(i.unit_price),
            }
            for i in body.items
        ],
        "total": str(body.total),
        "delivery_lat": body.delivery_lat,
        "delivery_lng": body.delivery_lng,
    }
    raw = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


# --- 2. Idempotent Order Creation ---
async def create_order_idempotent(
    db: AsyncSession,
    customer: User,
    body: CreateOrderRequest,
    idempotency_key: str | None,
) -> tuple[Order, bool]:
    payload_hash = _compute_payload_hash(body)

    if idempotency_key:
        existing_res = await db.execute(
            select(Order).where(
                Order.customer_id == customer.id,
                Order.idempotency_key == idempotency_key,
            )
        )
        existing = existing_res.scalar_one_or_none()
        if existing is not None:
            if existing.idempotency_hash != payload_hash:
                raise AppError(
                    status_code=status.HTTP_409_CONFLICT,
                    code="IDEMPOTENCY_CONFLICT",
                    message="Idempotency-Key was already used with a different request payload.",
                )
            return existing, False

    rest_res = await db.execute(
        select(User).where(
            User.id == body.restaurant_id,
            User.role == UserRole.RESTAURANT,
        )
    )
    restaurant = rest_res.scalar_one_or_none()
    if restaurant is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="RESTAURANT_NOT_FOUND",
            message="Specified restaurant does not exist.",
        )

    delivery_lat = (
        body.delivery_lat
        if body.delivery_lat is not None
        else (customer.lat if customer.lat is not None else restaurant.lat)
    )
    delivery_lng = (
        body.delivery_lng
        if body.delivery_lng is not None
        else (customer.lng if customer.lng is not None else restaurant.lng)
    )
    if delivery_lat is None or delivery_lng is None:
        raise AppError(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            code="MISSING_DELIVERY_LOCATION",
            message="delivery_lat and delivery_lng are required.",
        )

    serialized_items = [
        {
            "name": item.name,
            "quantity": item.quantity,
            "unit_price": float(item.unit_price),
        }
        for item in body.items
    ]

    order = Order(
        customer_id=customer.id,
        restaurant_id=restaurant.id,
        status=OrderStatus.PLACED,
        payment_status=PaymentStatus.PENDING,
        items=serialized_items,
        total=body.total,
        delivery_lat=delivery_lat,
        delivery_lng=delivery_lng,
        idempotency_key=idempotency_key,
        idempotency_hash=payload_hash if idempotency_key else None,
    )
    db.add(order)
    await db.flush()

    db.add(
        OrderStatusHistory(
            order_id=order.id,
            from_status=None,
            to_status=OrderStatus.PLACED.value,
            changed_by=customer.id,
            note="Order placed",
        )
    )

    try:
        await db.commit()
        await db.refresh(order)
        return order, True
    except IntegrityError:
        await db.rollback()
        if not idempotency_key:
            raise
        retry_res = await db.execute(
            select(Order).where(
                Order.customer_id == customer.id,
                Order.idempotency_key == idempotency_key,
            )
        )
        existing = retry_res.scalar_one_or_none()
        if existing is None:
            raise
        if existing.idempotency_hash != payload_hash:
            raise AppError(
                status_code=status.HTTP_409_CONFLICT,
                code="IDEMPOTENCY_CONFLICT",
                message="Idempotency-Key was already used with a different request payload.",
            )
        return existing, False


# --- 3. Authorized Order Lookup ---
async def get_order_for_actor(
    db: AsyncSession,
    order_id: uuid.UUID,
    actor: User,
) -> Order:
    result = await db.execute(select(Order).where(Order.id == order_id))
    order = result.scalar_one_or_none()
    if order is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="ORDER_NOT_FOUND",
            message=f"Order '{order_id}' was not found.",
        )

    if actor.role != UserRole.ADMIN:
        is_participant = actor.id in (
            order.customer_id,
            order.restaurant_id,
            order.rider_id,
        )
        if not is_participant:
            raise AppError(
                status_code=status.HTTP_403_FORBIDDEN,
                code="FORBIDDEN",
                message="You do not have permission to view this order.",
            )

    return order


# --- 4. Locked State Machine Transition ---
async def transition_order_status(
    db: AsyncSession,
    order_id: uuid.UUID,
    target_status: OrderStatus,
    actor: User,
    reason: str | None = None,
) -> Order:
    # Global lock order: orders -> users
    result = await db.execute(
        select(Order).where(Order.id == order_id).with_for_update()
    )
    order = result.scalar_one_or_none()
    if order is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="ORDER_NOT_FOUND",
            message=f"Order '{order_id}' was not found.",
        )

    previous_status = order.status
    validate_order_transition(order, target_status, actor)

    now = datetime.now(timezone.utc)
    order.status = target_status

    if target_status == OrderStatus.ACCEPTED:
        order.accepted_at = now
    elif target_status == OrderStatus.READY:
        order.ready_at = now
    elif target_status == OrderStatus.PICKED_UP:
        order.picked_up_at = now
    elif target_status == OrderStatus.DELIVERED:
        order.delivered_at = now
    elif target_status == OrderStatus.CANCELLED:
        order.cancelled_at = now
        order.cancellation_reason = reason

    assigned_rider_id = order.rider_id

    if (
        target_status in (OrderStatus.DELIVERED, OrderStatus.CANCELLED)
        and assigned_rider_id is not None
    ):
        rider_res = await db.execute(
            select(User).where(User.id == assigned_rider_id).with_for_update()
        )
        rider = rider_res.scalar_one_or_none()
        if rider is not None and rider.active_orders_count > 0:
            rider.active_orders_count -= 1

    db.add(
        OrderStatusHistory(
            order_id=order.id,
            from_status=previous_status.value,
            to_status=target_status.value,
            changed_by=actor.id,
            note=reason,
        )
    )

    await db.commit()
    await db.refresh(order)

    # Post-commit async side effects
    if target_status == OrderStatus.READY:
        await enqueue_dispatch_job(str(order.id))
    elif target_status == OrderStatus.PICKED_UP:
        await update_cached_order_status(str(order.id), OrderStatus.PICKED_UP.value)
    elif (
        target_status in (OrderStatus.DELIVERED, OrderStatus.CANCELLED)
        and assigned_rider_id is not None
    ):
        await remove_rider_active_order(str(assigned_rider_id), str(order.id))

    event_payload = await build_enriched_order_event(
        db=db, order=order, event_type="status_update"
    )
    await publish_order_event(str(order.id), event_payload)

    return order
