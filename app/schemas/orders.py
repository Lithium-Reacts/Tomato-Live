from datetime import datetime
from decimal import Decimal
import uuid

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.db.models import OrderStatus, PaymentStatus


# --- 1. Order Creation Schemas ---
class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class OrderItemIn(StrictModel):
    name: str = Field(min_length=1, max_length=120)
    quantity: int = Field(default=1, ge=1, le=50)
    unit_price: Decimal = Field(gt=0, max_digits=10, decimal_places=2)


class CreateOrderRequest(StrictModel):
    restaurant_id: uuid.UUID
    items: list[OrderItemIn] = Field(default_factory=list)
    total: Decimal | None = Field(default=None, gt=0, max_digits=10, decimal_places=2)
    delivery_lat: float | None = Field(default=None, ge=-90.0, le=90.0)
    delivery_lng: float | None = Field(default=None, ge=-180.0, le=180.0)

    @model_validator(mode="after")
    def validate_items_or_total(self) -> "CreateOrderRequest":
        if self.total is None and not self.items:
            raise ValueError("Provide either non-empty 'items' or a positive 'total'.")
        if self.total is None:
            self.total = sum(
                (item.unit_price * item.quantity for item in self.items),
                Decimal("0.00"),
            )
        return self


# --- 2. Order Status Transition Schema ---
class UpdateOrderStatusRequest(StrictModel):
    status: OrderStatus
    reason: str | None = Field(default=None, max_length=500)


# --- 3. Order Response Schema (Includes id, status, total) ---
class OrderResponse(BaseModel):
    id: str
    customer_id: str
    restaurant_id: str
    rider_id: str | None = None
    status: OrderStatus
    payment_status: PaymentStatus
    total: float
    items: list[dict]
    delivery_lat: float
    delivery_lng: float
    placed_at: datetime
    paid_at: datetime | None = None
    accepted_at: datetime | None = None
    ready_at: datetime | None = None
    picked_up_at: datetime | None = None
    delivered_at: datetime | None = None
    cancelled_at: datetime | None = None
    cancellation_reason: str | None = None
