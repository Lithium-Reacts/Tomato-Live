import json
from fastapi import APIRouter, Depends, Header, Request, status
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import AppError
from app.db.session import get_db
from app.schemas.payments import PaymentWebhookEvent, PaymentWebhookResponse
from app.services.payments import process_payment_webhook, verify_webhook_signature

router = APIRouter(prefix="/api/payments", tags=["Payments"])


# --- 1. Signed Payment Webhook Receiver (M6 Exact Contract) ---
@router.post(
    "/webhook",
    response_model=PaymentWebhookResponse,
    summary="Receive and verify signed payment webhooks idempotently",
)
async def payment_webhook(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Signature"),
    db: AsyncSession = Depends(get_db),
) -> PaymentWebhookResponse:
    # 1. Read untouched raw bytes first for exact HMAC-SHA256 verification
    raw_body = await request.body()

    # 2. Verify X-Signature & timestamp replay window BEFORE parsing JSON
    sig_timestamp = verify_webhook_signature(
        header_value=x_signature,
        raw_body=raw_body,
    )

    # 3. Parse and validate JSON payload
    try:
        parsed_json = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        raise AppError(
            status_code=status.HTTP_400_BAD_REQUEST,
            code="INVALID_JSON",
            message="Webhook body is not valid JSON.",
        )

    try:
        event = PaymentWebhookEvent.model_validate(parsed_json)
    except ValidationError as exc:
        formatted = [
            {
                "field": ".".join(str(loc) for loc in err["loc"]),
                "message": err["msg"],
                "type": err["type"],
            }
            for err in exc.errors()
        ]
        raise AppError(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            code="VALIDATION_ERROR",
            message="Invalid payment webhook payload.",
            details=formatted,
        )

    # 4. Idempotently persist & update order payment_status
    return await process_payment_webhook(
        db=db,
        event=event,
        signature_timestamp=sig_timestamp,
    )
