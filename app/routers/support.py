from fastapi import APIRouter, Depends, Query
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.models import DelayReason, OpsDelayClassification, User, UserRole
from app.db.session import get_db
from app.dependencies.auth import get_current_user, require_roles
from app.schemas.support import (
    OpsDelayItem,
    OpsDelaysResponse,
    SupportAskRequest,
    SupportAskResponse,
)
from app.services.support_agent import answer_support_question

router = APIRouter(prefix="/api/support", tags=["AI Support & Ops"])


# --- 1. Grounded AI Support Endpoint (M7) ---
@router.post(
    "/ask",
    response_model=SupportAskResponse,
    summary="Answer 'where is my order?' / 'why is it late?' grounded strictly in live tool calls",
)
async def ask_support(
    body: SupportAskRequest,
    actor: User = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
) -> SupportAskResponse:
    return await answer_support_question(
        db=db,
        actor=actor,
        question=body.question,
        order_id=body.order_id,
    )


# --- 2. Ops Delay Classification Feed (Admin Only) ---
@router.get(
    "/ops/delays",
    response_model=OpsDelaysResponse,
    summary="Ops feed of classified order delays (admin only)",
)
async def list_ops_delays(
    reason: DelayReason | None = Query(default=None),
    limit: int = Query(default=50, ge=1, le=200),
    admin: User = Depends(require_roles(UserRole.ADMIN)),
    db: AsyncSession = Depends(get_db),
) -> OpsDelaysResponse:
    stmt = (
        select(OpsDelayClassification)
        .order_by(OpsDelayClassification.created_at.desc())
        .limit(limit)
    )
    if reason is not None:
        stmt = stmt.where(OpsDelayClassification.reason == reason)

    rows = (await db.execute(stmt)).scalars().all()
    return OpsDelaysResponse(
        delays=[
            OpsDelayItem(
                id=str(r.id),
                order_id=str(r.order_id),
                order_status=r.order_status,
                reason=r.reason,
                severity=r.severity,
                summary=r.summary,
                evidence=r.evidence,
                created_at=r.created_at,
            )
            for r in rows
        ]
    )
