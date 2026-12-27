import uuid
from fastapi import APIRouter, Depends, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import AppError
from app.core.redis import RIDER_OFFLINE_TTL_SECONDS
from app.db.models import User, UserRole
from app.db.session import get_db
from app.dependencies.auth import require_roles
from app.schemas.riders import (
    AcceptOfferResponse,
    RiderLocationPingRequest,
    RiderLocationPingResponse,
    RiderOfferItem,
    RiderOffersResponse,
)
from app.services.dispatch import accept_dispatch_offer, get_pending_offers_for_rider
from app.services.geo import record_rider_location

router = APIRouter(prefix="/api/riders", tags=["Riders & Dispatch"])


# --- 1. Ownership Guard ---
def _ensure_rider_self_or_admin(actor: User, rider_id: uuid.UUID) -> None:
    if actor.role != UserRole.ADMIN and actor.id != rider_id:
        raise AppError(
            status_code=status.HTTP_403_FORBIDDEN,
            code="FORBIDDEN",
            message="You can only access or update your own rider resources.",
        )


# --- 2. High-Frequency Rider Location Ingestion (M3) ---
@router.post(
    "/{rider_id}/location",
    response_model=RiderLocationPingResponse,
    summary="Ingest high-frequency rider GPS pings (Redis GEO + 60s online TTL)",
)
async def update_rider_location(
    rider_id: uuid.UUID,
    body: RiderLocationPingRequest,
    actor: User = Depends(require_roles(UserRole.RIDER, UserRole.ADMIN)),
) -> RiderLocationPingResponse:
    _ensure_rider_self_or_admin(actor, rider_id)
    recorded_at = await record_rider_location(
        rider_id=str(rider_id),
        lat=body.lat,
        lng=body.lng,
    )
    return RiderLocationPingResponse(
        rider_id=str(rider_id),
        lat=body.lat,
        lng=body.lng,
        online_ttl_seconds=RIDER_OFFLINE_TTL_SECONDS,
        recorded_at=recorded_at,
    )


# --- 3. Active Dispatch Offers List (Exact Test Hook Contract) ---
@router.get(
    "/{rider_id}/offers",
    response_model=RiderOffersResponse,
    summary="List active pending dispatch offers for a rider",
)
async def list_rider_offers(
    rider_id: uuid.UUID,
    actor: User = Depends(require_roles(UserRole.RIDER, UserRole.ADMIN)),
    db: AsyncSession = Depends(get_db),
) -> RiderOffersResponse:
    _ensure_rider_self_or_admin(actor, rider_id)
    offers = await get_pending_offers_for_rider(db=db, rider_id=rider_id)
    return RiderOffersResponse(
        offers=[
            RiderOfferItem(offer_id=str(o.id), order_id=str(o.order_id))
            for o in offers
        ]
    )


# --- 4. Atomic Offer Acceptance (M4) ---
@router.post(
    "/{rider_id}/offers/{offer_id}/accept",
    response_model=AcceptOfferResponse,
    summary="Atomically accept a dispatch offer within its 30-second window",
)
async def accept_offer(
    rider_id: uuid.UUID,
    offer_id: uuid.UUID,
    actor: User = Depends(require_roles(UserRole.RIDER, UserRole.ADMIN)),
    db: AsyncSession = Depends(get_db),
) -> AcceptOfferResponse:
    _ensure_rider_self_or_admin(actor, rider_id)
    offer = await accept_dispatch_offer(
        db=db,
        rider_id=rider_id,
        offer_id=offer_id,
    )
    return AcceptOfferResponse(
        offer_id=str(offer.id),
        order_id=str(offer.order_id),
        rider_id=str(offer.rider_id),
        status=offer.status.value,
        accepted_at=offer.responded_at,
    )
