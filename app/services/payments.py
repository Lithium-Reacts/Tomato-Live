from datetime import datetime, timezone
import hashlib
import hmac
import time

from fastapi import status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.exceptions import AppError
from app.core.redis import publish_order_event
from app.db.models import (
    Order,
    OrderStatus,
    OrderStatusHistory,
    PaymentStatus,
    ProcessedWebhook,
)
from app.schemas.payments import PaymentWebhookEvent, PaymentWebhookResponse
from app.services.tracking import build_enriched_order_event


# --- 1. Signature Parser & HMAC-SHA256 Verifier ---
def parse_signature_header(header_value: str | None) -> tuple[int, list[str]]:
    """Parses 'X-Signature: t=<unix seconds>,v1=<hex signature>'."""
    if not header_value or not header_value.strip():
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="MISSING_WEBHOOK_SIGNATURE",
            message="Missing X-Signature header.",
        )

    timestamp: int | None = None
    signatures: list[str] = []

    for part in header_value.split(","):
        piece = part.strip()
        if not piece or "=" not in piece:
            continue
        key, val = piece.split("=", 1)
        key = key.strip()
        val = val.strip()
        if key == "t":
            try:
                timestamp = int(val)
            except ValueError:
                raise AppError(
                    status_code=status.HTTP_401_UNAUTHORIZED,
                    code="INVALID_WEBHOOK_SIGNATURE",
                    message="Webhook signature timestamp 't' must be an integer Unix timestamp.",
                )
        elif key == "v1" and val:
            signatures.append(val.lower())

    if timestamp is None or not signatures:
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="INVALID_WEBHOOK_SIGNATURE",
            message="Malformed X-Signature header. Expected 't=<unix>,v1=<hex>'.",
        )

    return timestamp, signatures


def compute_webhook_signature(secret: str, timestamp: int, raw_body: bytes) -> str:
    """Computes hex HMAC-SHA256(secret, '<t>.<raw body>') directly over raw bytes."""
    signed_payload = f"{timestamp}.".encode("utf-8") + raw_body
    return hmac.new(
        secret.encode("utf-8"),
        signed_payload,
        hashlib.sha256,
    ).hexdigest()


def verify_webhook_signature(
    header_value: str | None,
    raw_body: bytes,
    secret: str | None = None,
    tolerance_seconds: int | None = None,
    now_unix: int | None = None,
) -> int:
    signing_secret = secret if secret is not None else settings.WEBHOOK_SECRET
    tolerance = (
        tolerance_seconds
        if tolerance_seconds is not None
        else settings.WEBHOOK_TOLERANCE_SECONDS
    )
    current_ts = now_unix if now_unix is not None else int(time.time())

    timestamp, provided_sigs = parse_signature_header(header_value)

    if abs(current_ts - timestamp) > tolerance:
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="WEBHOOK_TIMESTAMP_EXPIRED",
            message="Webhook timestamp is outside the allowed replay window.",
            details={"tolerance_seconds": tolerance},
        )

    expected_sig = compute_webhook_signature(signing_secret, timestamp, raw_body)
    if not any(hmac.compare_digest(expected_sig, sig) for sig in provided_sigs):
        raise AppError(
            status_code=status.HTTP_401_UNAUTHORIZED,
            code="INVALID_WEBHOOK_SIGNATURE",
            message="Webhook HMAC signature verification failed.",
        )

    return timestamp


# --- 2. Idempotent Payment Webhook Processor ---
async def process_payment_webhook(
    db: AsyncSession,
    event: PaymentWebhookEvent,
    signature_timestamp: int,
) -> PaymentWebhookResponse:
    # Fast-path idempotency check
    existing_res = await db.execute(
        select(ProcessedWebhook).where(ProcessedWebhook.event_id == event.id)
    )
    if existing_res.scalar_one_or_none() is not None:
        order_res = await db.execute(
            select(Order).where(Order.id == event.data.order_id)
        )
        existing_order = order_res.scalar_one_or_none()
        return PaymentWebhookResponse(
            received=True,
            event_id=event.id,
            order_id=str(event.data.order_id),
            payment_status=(
                existing_order.payment_status.value if existing_order else "UNKNOWN"
            ),
            order_status=existing_order.status.value if existing_order else "UNKNOWN",
            duplicate=True,
        )

    # Global lock order: orders first
    order_res = await db.execute(
        select(Order).where(Order.id == event.data.order_id).with_for_update()
    )
    order = order_res.scalar_one_or_none()
    if order is None:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="ORDER_NOT_FOUND",
            message=f"Order '{event.data.order_id}' was not found.",
        )

    db.add(
        ProcessedWebhook(
            event_id=event.id,
            event_type=event.type,
            order_id=order.id,
            amount=event.data.amount,
            signature_timestamp=signature_timestamp,
        )
    )

    now = datetime.now(timezone.utc)
    state_changed = False

    if event.type == "payment.succeeded":
        if order.payment_status != PaymentStatus.PAID:
            order.payment_status = PaymentStatus.PAID
            order.paid_at = now
            state_changed = True

            if (
                settings.AUTO_ACCEPT_ON_PAYMENT
                and order.status == OrderStatus.PLACED
            ):
                order.status = OrderStatus.ACCEPTED
                order.accepted_at = now
                db.add(
                    OrderStatusHistory(
                        order_id=order.id,
                        from_status=OrderStatus.PLACED.value,
                        to_status=OrderStatus.ACCEPTED.value,
                        changed_by=order.restaurant_id,
                        note=f"Auto-accepted after payment webhook {event.id}",
                    )
                )

    elif event.type == "payment.failed":
        if order.payment_status == PaymentStatus.PENDING:
            order.payment_status = PaymentStatus.FAILED
            state_changed = True

    try:
        await db.commit()
        await db.refresh(order)
    except IntegrityError:
        await db.rollback()
        refetch = await db.execute(
            select(Order).where(Order.id == event.data.order_id)
        )
        existing_order = refetch.scalar_one_or_none()
        return PaymentWebhookResponse(
            received=True,
            event_id=event.id,
            order_id=str(event.data.order_id),
            payment_status=(
                existing_order.payment_status.value if existing_order else "UNKNOWN"
            ),
            order_status=existing_order.status.value if existing_order else "UNKNOWN",
            duplicate=True,
        )

    if state_changed:
        payload = await build_enriched_order_event(
            db=db,
            order=order,
            event_type="payment_updated",
        )
        await publish_order_event(str(order.id), payload)

    return PaymentWebhookResponse(
        received=True,
        event_id=event.id,
        order_id=str(order.id),
        payment_status=order.payment_status.value,
        order_status=order.status.value,
        duplicate=False,
    )
