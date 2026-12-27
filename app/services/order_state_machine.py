from fastapi import status

from app.core.exceptions import AppError
from app.db.models import Order, OrderStatus, PaymentStatus, User, UserRole

# --- 1. Legal Transition Graph & Role Matrix ---
ALLOWED_TRANSITIONS: dict[OrderStatus, set[OrderStatus]] = {
    OrderStatus.PLACED: {OrderStatus.ACCEPTED, OrderStatus.CANCELLED},
    OrderStatus.ACCEPTED: {OrderStatus.READY, OrderStatus.CANCELLED},
    OrderStatus.READY: {OrderStatus.PICKED_UP, OrderStatus.CANCELLED},
    OrderStatus.PICKED_UP: {OrderStatus.DELIVERED},
    OrderStatus.DELIVERED: set(),
    OrderStatus.CANCELLED: set(),
}

TARGET_STATUS_ROLES: dict[OrderStatus, set[UserRole]] = {
    OrderStatus.ACCEPTED: {UserRole.RESTAURANT, UserRole.ADMIN},
    OrderStatus.READY: {UserRole.RESTAURANT, UserRole.ADMIN},
    OrderStatus.PICKED_UP: {UserRole.RIDER, UserRole.ADMIN},
    OrderStatus.DELIVERED: {UserRole.RIDER, UserRole.ADMIN},
    OrderStatus.CANCELLED: {UserRole.CUSTOMER, UserRole.RESTAURANT, UserRole.ADMIN},
}


# --- 2. Transition & Guard Validator ---
def validate_order_transition(
    order: Order,
    target_status: OrderStatus,
    actor: User,
) -> None:
    current_status = order.status

    # 1. Legal state graph edge
    if target_status not in ALLOWED_TRANSITIONS[current_status]:
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="ILLEGAL_STATUS_TRANSITION",
            message=(
                f"Cannot transition order from '{current_status.value}' "
                f"to '{target_status.value}'."
            ),
            details={
                "current_status": current_status.value,
                "requested_status": target_status.value,
                "allowed_next_statuses": sorted(
                    s.value for s in ALLOWED_TRANSITIONS[current_status]
                ),
            },
        )

    # 2. Actor role authorization
    allowed_roles = TARGET_STATUS_ROLES.get(target_status, set())
    if actor.role not in allowed_roles:
        raise AppError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="FORBIDDEN_STATUS_TRANSITION",
            message=(
                f"Role '{actor.role.value}' cannot move an order to "
                f"'{target_status.value}'."
            ),
        )

    # 3. Resource ownership (admins bypass ownership checks)
    if actor.role == UserRole.CUSTOMER and order.customer_id != actor.id:
        raise AppError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="FORBIDDEN",
            message="You can only modify your own orders.",
        )

    if actor.role == UserRole.RESTAURANT and order.restaurant_id != actor.id:
        raise AppError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="FORBIDDEN",
            message="You can only update orders belonging to your restaurant.",
        )

    if actor.role == UserRole.RIDER and order.rider_id != actor.id:
        raise AppError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="FORBIDDEN",
            message="Only the rider assigned to this order can update its delivery status.",
        )

    # 4. Business guards (M6 payment gating & M4 rider assignment check)
    if (
        target_status == OrderStatus.ACCEPTED
        and order.payment_status != PaymentStatus.PAID
    ):
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="PAYMENT_REQUIRED",
            message="Order cannot be accepted until payment has succeeded.",
        )

    if target_status == OrderStatus.PICKED_UP and order.rider_id is None:
        raise AppError(
            status_code=status.HTTP_409_CONFLICT,
            code="NO_RIDER_ASSIGNED",
            message="Order cannot be marked PICKED_UP before a rider is assigned.",
        )
