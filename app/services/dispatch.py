from datetime import datetime, timedelta, timezone
import logging
import uuid

from fastapi import status
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.dispatch_queue import (
    cancel_offer_timeout,
    enqueue_dispatch_job,
    schedule_dispatch_retry,
    schedule_offer_timeout,
)
from app.core.exceptions import AppError
from app.core.redis import cache_rider_active_order, publish_order_event
from app.db.models import DispatchOffer, OfferStatus, Order, OrderStatus, User, UserRole
from app.services.geo import find_nearest_online_riders
from app.services.tracking import build_enriched_order_event

logger = logging.getLogger("tomato.dispatch")

OFFER_TTL_SECONDS = 30
SEARCH_RADII_KM = (5.0, 15.0, 50.0)
NO_RIDER_RETRY_DELAY_SECONDS = 2.0
MAX_DISPATCH_ROUNDS = 10


# --- 1. List Active Pending Offers for a Rider ---
async def get_pending_offers_for_rider(
    db: AsyncSession, rider_id: uuid.UUID
) -> list[DispatchOffer]:
    now = datetime.now(timezone.utc)
    result = await db.execute(
        select(DispatchOffer)
        .where(
            DispatchOffer.rider_id == rider_id,
            DispatchOffer.status == OfferStatus.PENDING,
            DispatchOffer.expires_at > now,
        )
        .order_by(DispatchOffer.created_at.asc())
    )
    return list(result.scalars().all())


# --- 2. Async Worker Dispatch Matching ---
async def dispatch_order(
    db: AsyncSession,
    order_id: uuid.UUID,
    attempt_round: int = 1,
) -> DispatchOffer | None:
    """
    Runs exclusively in the async background worker.
    Global lock order: orders -> dispatch_offers -> users.
    """
    now = datetime.now(timezone.utc)

    # 1. Lock Order row FIRST
    order_res = await db.execute(
        select(Order).where(Order.id == order_id).with_for_update()
    )
    order = order_res.scalar_one_or_none()
    if order is None:
        return None

    if order.status != OrderStatus.READY or order.rider_id is not None:
        await db.rollback()
        return None

    # 2. Check existing PENDING offer SECOND
    pending_res = await db.execute(
        select(DispatchOffer)
        .where(
            DispatchOffer.order_id == order.id,
            DispatchOffer.status == OfferStatus.PENDING,
        )
        .with_for_update()
    )
    existing_pending = pending_res.scalar_one_or_none()
    if existing_pending is not None:
        if existing_pending.expires_at > now:
            await db.rollback()
            return existing_pending
        existing_pending.status = OfferStatus.EXPIRED
        existing_pending.responded_at = now
        await db.flush()

    # 3. Load restaurant coordinates
    rest_res = await db.execute(select(User).where(User.id == order.restaurant_id))
    restaurant = rest_res.scalar_one_or_none()
    if restaurant is None or restaurant.lat is None or restaurant.lng is None:
        await db.rollback()
        logger.warning("Order %s skipped: restaurant missing coordinates", order.id)
        return None

    # 4. Exclude riders already tried in this attempt_round
    tried_res = await db.execute(
        select(DispatchOffer.rider_id).where(
            DispatchOffer.order_id == order.id,
            DispatchOffer.attempt_round == attempt_round,
        )
    )
    excluded_riders: set[uuid.UUID] = set(tried_res.scalars().all())

    # 5. Find nearest online rider with available capacity
    selected_rider: User | None = None
    saw_any_online_rider = False

    for radius_km in SEARCH_RADII_KM:
        nearby = await find_nearest_online_riders(
            lat=restaurant.lat,
            lng=restaurant.lng,
            radius_km=radius_km,
            limit=100,
        )
        if nearby:
            saw_any_online_rider = True

        candidate_uuids: list[uuid.UUID] = []
        for rid_str, _ in nearby:
            try:
                rid_uuid = uuid.UUID(rid_str)
            except ValueError:
                continue
            if rid_uuid not in excluded_riders:
                candidate_uuids.append(rid_uuid)

        if not candidate_uuids:
            continue

        for rid_uuid in candidate_uuids:
            # Lock Rider row THIRD with SKIP LOCKED for high burst throughput
            rider_res = await db.execute(
                select(User)
                .where(
                    User.id == rid_uuid,
                    User.role == UserRole.RIDER,
                    User.active_orders_count < User.capacity,
                )
                .with_for_update(skip_locked=True)
            )
            rider = rider_res.scalar_one_or_none()
            if rider is None:
                continue

            in_flight_res = await db.execute(
                select(func.count(DispatchOffer.id)).where(
                    DispatchOffer.rider_id == rider.id,
                    DispatchOffer.status == OfferStatus.PENDING,
                    DispatchOffer.expires_at > now,
                )
            )
            pending_count = int(in_flight_res.scalar_one() or 0)

            if rider.active_orders_count + pending_count < rider.capacity:
                selected_rider = rider
                break

        if selected_rider is not None:
            break

    # 6. No rider available right now -> schedule short delayed retry
    if selected_rider is None:
        await db.rollback()
        next_round = attempt_round
        if saw_any_online_rider and excluded_riders:
            next_round = attempt_round + 1
        if next_round <= MAX_DISPATCH_ROUNDS:
            await schedule_dispatch_retry(
                order_id=str(order_id),
                delay_seconds=NO_RIDER_RETRY_DELAY_SECONDS,
                attempt_round=next_round,
            )
        else:
            logger.error("Order %s exhausted max dispatch rounds", order_id)
        return None

    # 7. Persist 30-second PENDING offer
    expires_at = now + timedelta(seconds=OFFER_TTL_SECONDS)
    offer = DispatchOffer(
        order_id=order.id,
        rider_id=selected_rider.id,
        attempt_round=attempt_round,
        status=OfferStatus.PENDING,
        expires_at=expires_at,
    )
    db.add(offer)

    try:
        await db.commit()
        await db.refresh(offer)
    except IntegrityError:
        await db.rollback()
        return None

    # 8. Schedule 30-second expiration timer in Redis ZSET
    await schedule_offer_timeout(str(offer.id), expires_at.timestamp())
    logger.info(
        "Offered order=%s -> rider=%s (offer=%s, round=%d)",
        order.id,
        selected_rider.id,
        offer.id,
        attempt_round,
    )
    return offer


# --- 3. Concurrency-Safe Atomic Offer Acceptance ---
async def accept_dispatch_offer(
    db: AsyncSession,
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
) -> DispatchOffer:
    """
    Global lock order: orders -> dispatch_offers -> users.
    Zero double assignments, zero capacity overruns, strict 30s timeout enforcement.
    """
    now = datetime.now(timezone.utc)

    peek_res = await db.execute(
        select(DispatchOffer.order_id, DispatchOffer.rider_id).where(
            DispatchOffer.id == offer_id
        )
    )
    peek = peek_res.first()
    if peek is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="OFFER_NOT_FOUND",
            message=f"Offer '{offer_id}' does not exist.",
        )

    target_order_id, offer_owner_id = peek
    if offer_owner_id != rider_id:
        raise AppError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="FORBIDDEN",
            message="You can only accept offers assigned to you.",
        )

    # 1. Lock Order row FIRST
    order_res = await db.execute(
        select(Order).where(Order.id == target_order_id).with_for_update()
    )
    order = order_res.scalar_one_or_none()
    if order is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="ORDER_NOT_FOUND",
            message="Associated order does not exist.",
        )

    # 2. Lock DispatchOffer row SECOND
    offer_res = await db.execute(
        select(DispatchOffer).where(DispatchOffer.id == offer_id).with_for_update()
    )
    offer = offer_res.scalar_one_or_none()
    if offer is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="OFFER_NOT_FOUND",
            message=f"Offer '{offer_id}' does not exist.",
        )

    # 3. Strict 30-second timeout check
    if offer.status == OfferStatus.EXPIRED or (
        offer.status == OfferStatus.PENDING and offer.expires_at <= now
    ):
        re_enqueue = False
        if offer.status == OfferStatus.PENDING:
            offer.status = OfferStatus.EXPIRED
            offer.responded_at = now
            re_enqueue = order.status == OrderStatus.READY and order.rider_id is None
            await db.commit()
        else:
            await db.rollback()

        if re_enqueue:
            await enqueue_dispatch_job(
                order_id=str(order.id),
                attempt_round=offer.attempt_round,
            )

        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="OFFER_EXPIRED",
            message="Offer has expired (30-second acceptance window elapsed).",
        )

    if offer.status != OfferStatus.PENDING:
        await db.rollback()
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="OFFER_NOT_PENDING",
            message=f"Offer cannot be accepted in status '{offer.status.value}'.",
        )

    # 4. Prevent double assignment
    if order.status != OrderStatus.READY or order.rider_id is not None:
        offer.status = OfferStatus.CANCELLED
        offer.responded_at = now
        await db.commit()
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="ORDER_ALREADY_ASSIGNED",
            message="Order is no longer available for dispatch.",
        )

    # 5. Lock Rider row THIRD and verify carrying capacity
    rider_res = await db.execute(
        select(User).where(User.id == rider_id).with_for_update()
    )
    rider = rider_res.scalar_one_or_none()
    if rider is None or rider.role != UserRole.RIDER:
        await db.rollback()
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="RIDER_NOT_FOUND",
            message="Rider account not found.",
        )

    if rider.active_orders_count >= rider.capacity:
        offer.status = OfferStatus.REJECTED
        offer.responded_at = now
        await db.commit()
        await enqueue_dispatch_job(
            order_id=str(order.id),
            attempt_round=offer.attempt_round,
        )
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="RIDER_AT_CAPACITY",
            message=f"Rider is already at maximum capacity ({rider.capacity}).",
        )

    rest_res = await db.execute(select(User).where(User.id == order.restaurant_id))
    restaurant = rest_res.scalar_one_or_none()

    # 6. Atomic commit
    offer.status = OfferStatus.ACCEPTED
    offer.responded_at = now
    order.rider_id = rider.id
    rider.active_orders_count += 1

    await db.commit()
    await db.refresh(offer)
    await db.refresh(order)

    # 7. Post-commit Redis cache & live tracking broadcast
    await cancel_offer_timeout(str(offer.id))
    if restaurant and restaurant.lat is not None and restaurant.lng is not None:
        await cache_rider_active_order(
            rider_id=str(rider.id),
            order_id=str(order.id),
            status=order.status.value,
            restaurant_lat=restaurant.lat,
            restaurant_lng=restaurant.lng,
            delivery_lat=order.delivery_lat,
            delivery_lng=order.delivery_lng,
        )

    event_payload = await build_enriched_order_event(
        db=db, order=order, event_type="rider_assigned"
    )
    await publish_order_event(str(order.id), event_payload)

    return offer


# --- 4. 30-Second Offer Timeout Expiry ---
async def expire_offer_if_pending(db: AsyncSession, offer_id: uuid.UUID) -> bool:
    now = datetime.now(timezone.utc)

    peek_res = await db.execute(
        select(DispatchOffer.order_id).where(DispatchOffer.id == offer_id)
    )
    order_id = peek_res.scalar_one_or_none()
    if order_id is None:
        return False

    order_res = await db.execute(
        select(Order).where(Order.id == order_id).with_for_update()
    )
    order = order_res.scalar_one_or_none()
    if order is None:
        await db.rollback()
        return False

    offer_res = await db.execute(
        select(DispatchOffer).where(DispatchOffer.id == offer_id).with_for_update()
    )
    offer = offer_res.scalar_one_or_none()
    if offer is None or offer.status != OfferStatus.PENDING:
        await db.rollback()
        return False

    if offer.expires_at > now:
        await db.rollback()
        await schedule_offer_timeout(str(offer_id), offer.expires_at.timestamp())
        return False

    offer.status = OfferStatus.EXPIRED
    offer.responded_at = now
    attempt_round = offer.attempt_round
    should_redispatch = order.status == OrderStatus.READY and order.rider_id is None

    await db.commit()

    if should_redispatch:
        await enqueue_dispatch_job(
            order_id=str(order.id),
            attempt_round=attempt_round,
        )
        logger.info("Expired offer=%s; re-enqueued order=%s", offer_id, order.id)
    return True
