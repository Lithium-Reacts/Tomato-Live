import uuid
from fastapi import APIRouter, Depends, Request
from fastapi.responses import StreamingResponse

from app.db.models import User
from app.db.session import AsyncSessionLocal
from app.dependencies.auth import get_current_user, get_current_user_sse
from app.schemas.tracking import TrackingEvent
from app.services.tracking import build_tracking_snapshot, order_sse_event_stream

router = APIRouter(prefix="/api/orders", tags=["Live Tracking"])


# --- 1. Server-Sent Events (SSE) Live Tracking Stream (M5) ---
@router.get(
    "/{order_id}/track",
    summary="Subscribe to real-time order status, rider location, and ETA via SSE",
    responses={
        200: {
            "description": "Server-Sent Events stream (`text/event-stream`)",
            "content": {"text/event-stream": {}},
        }
    },
)
async def track_order_sse(
    order_id: uuid.UUID,
    request: Request,
    actor: User = Depends(get_current_user_sse),
) -> StreamingResponse:
    # Short-lived DB session: authorize & capture snapshot, then release DB connection
    async with AsyncSessionLocal() as db:
        snapshot = await build_tracking_snapshot(db=db, order_id=order_id, actor=actor)

    return StreamingResponse(
        order_sse_event_stream(
            request=request,
            order_id=order_id,
            initial_snapshot=snapshot,
        ),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


# --- 2. JSON Tracking Snapshot Endpoint ---
@router.get(
    "/{order_id}/tracking",
    response_model=TrackingEvent,
    summary="Fetch a single JSON tracking snapshot (current status, rider location, ETA)",
)
async def get_order_tracking_snapshot(
    order_id: uuid.UUID,
    actor: User = Depends(get_current_user),
) -> TrackingEvent:
    async with AsyncSessionLocal() as db:
        return await build_tracking_snapshot(db=db, order_id=order_id, actor=actor)
