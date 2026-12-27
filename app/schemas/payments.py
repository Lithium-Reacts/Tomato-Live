from decimal import Decimal
import uuid
from pydantic import BaseModel, ConfigDict, Field


# --- 1. Payment Webhook Payload (Exact Contract) ---
class PaymentWebhookData(BaseModel):
    model_config = ConfigDict(extra="allow")

    order_id: uuid.UUID
    amount: Decimal = Field(gt=0)


class PaymentWebhookEvent(BaseModel):
    model_config = ConfigDict(extra="allow")

    id: str = Field(min_length=1, max_length=255)
    type: str = Field(min_length=1, max_length=100)
    data: PaymentWebhookData


# --- 2. Payment Webhook Response ---
class PaymentWebhookResponse(BaseModel):
    received: bool = True
    event_id: str
    order_id: str
    payment_status: str
    order_status: str
    duplicate: bool = False
