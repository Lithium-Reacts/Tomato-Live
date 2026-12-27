import random
import uuid
from fastapi import APIRouter, Depends, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.core.exceptions import AppError
from app.core.security import create_access_token, hash_password
from app.db.models import User, UserRole
from app.db.session import get_db
from app.schemas.auth import (
    EvalActorOut,
    EvalActorsRequest,
    EvalActorsResponse,
    EvalRiderOut,
)

router = APIRouter(prefix="/api/eval", tags=["Eval Hooks"])

# --- 1. Precomputed Hash & Coordinate Jitter Helper ---
_EVAL_PASSWORD_HASH = hash_password("eval-actor-pass")


def _jitter(coord: float, delta: float = 0.005) -> float:
    return round(coord + random.uniform(-delta, delta), 6)


# --- 2. Automated Eval Actors Seeding Endpoint (Exact Contract) ---
@router.post(
    "/actors",
    response_model=EvalActorsResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Seed test riders, restaurants, and customers with valid JWTs (env-flag gated)",
)
async def create_eval_actors(
    body: EvalActorsRequest,
    db: AsyncSession = Depends(get_db),
) -> EvalActorsResponse:
    if not settings.ENABLE_EVAL_HOOKS:
        raise AppError(
            status_code=status.HTTP_404_NOT_FOUND,
            code="NOT_FOUND",
            message="Eval hooks are disabled on this environment.",
        )

    riders_out: list[EvalRiderOut] = []
    restaurants_out: list[EvalActorOut] = []
    customers_out: list[EvalActorOut] = []
    users_to_create: list[User] = []

    for i in range(body.riders):
        uid = uuid.uuid4()
        users_to_create.append(
            User(
                id=uid,
                email=f"rider-{uid.hex[:10]}@eval.tomato.local",
                name=f"Eval Rider {i + 1}",
                password_hash=_EVAL_PASSWORD_HASH,
                role=UserRole.RIDER,
                capacity=body.rider_capacity,
                lat=_jitter(body.near.lat),
                lng=_jitter(body.near.lng),
            )
        )
        riders_out.append(
            EvalRiderOut(
                id=str(uid),
                token=create_access_token(str(uid), UserRole.RIDER.value),
                capacity=body.rider_capacity,
            )
        )

    for i in range(body.restaurants):
        uid = uuid.uuid4()
        users_to_create.append(
            User(
                id=uid,
                email=f"rest-{uid.hex[:10]}@eval.tomato.local",
                name=f"Eval Restaurant {i + 1}",
                password_hash=_EVAL_PASSWORD_HASH,
                role=UserRole.RESTAURANT,
                capacity=1,
                lat=_jitter(body.near.lat),
                lng=_jitter(body.near.lng),
            )
        )
        restaurants_out.append(
            EvalActorOut(
                id=str(uid),
                token=create_access_token(str(uid), UserRole.RESTAURANT.value),
            )
        )

    for i in range(body.customers):
        uid = uuid.uuid4()
        users_to_create.append(
            User(
                id=uid,
                email=f"cust-{uid.hex[:10]}@eval.tomato.local",
                name=f"Eval Customer {i + 1}",
                password_hash=_EVAL_PASSWORD_HASH,
                role=UserRole.CUSTOMER,
                capacity=1,
                lat=_jitter(body.near.lat),
                lng=_jitter(body.near.lng),
            )
        )
        customers_out.append(
            EvalActorOut(
                id=str(uid),
                token=create_access_token(str(uid), UserRole.CUSTOMER.value),
            )
        )

    db.add_all(users_to_create)
    await db.commit()

    return EvalActorsResponse(
        riders=riders_out,
        restaurants=restaurants_out,
        customers=customers_out,
    )
