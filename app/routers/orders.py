import uuid
from fastapi import APIRouter, Depends, Header, Response, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import User, UserRole
from app.db.session import get_db
from app.dependencies.auth import get_current_user, require_roles
from app.schemas.orders import (
    CreateOrderRequest,
    OrderResponse,
    UpdateOrderStatusRequest,
)
from app.services.orders import (
    create_order_idempotent,
    get_order_for_actor,
    serialize_order,
    transition_order_status,
)

router = APIRouter(prefix="/api/orders", tags=["Orders"])


# --- 1. Idempotent Order Creation ---
@router.post(
    "",
    response_model=OrderResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create an order idempotently using the Idempotency-Key header",
)
async def create_order(
    body: CreateOrderRequest,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    customer: User = Depends(require_roles(UserRole.CUSTOMER, UserRole.ADMIN)),
    db: AsyncSession = Depends(get_db),
) -> OrderResponse:
    order, created_new = await create_order_idempotent(
        db=db,
        customer=customer,
        body=body,
        idempotency_key=idempotency_key,
    )
    response.status_code = (
        status.HTTP_201_CREATED if created_new else status.HTTP_200_OK
    )
    return serialize_order(order)


# --- 2. Order Retrieval ---
@router.get(
    "/{order_id}",
    response_model=OrderResponse,
    summary="Fetch order details (includes id, status, and total)",
)
async def get_order(
    order_id: uuid.UUID,
    actor: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> OrderResponse:
    order = await get_order_for_actor(db=db, order_id=order_id, actor=actor)
    return serialize_order(order)


# --- 3. State Machine Status Transition ---
@router.post(
    "/{order_id}/status",
    response_model=OrderResponse,
    summary="Transition order status along the legal state machine",
)
async def update_order_status(
    order_id: uuid.UUID,
    body: UpdateOrderStatusRequest,
    actor: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> OrderResponse:
    order = await transition_order_status(
        db=db,
        order_id=order_id,
        target_status=body.status,
        actor=actor,
        reason=body.reason,
    )
    return serialize_order(order)
