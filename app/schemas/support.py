from datetime import datetime
from typing import Any
import uuid
from pydantic import BaseModel, ConfigDict, Field

from app.db.models import DelayReason, DelaySeverity


# --- 1. Support Ask Request & Tool Trace ---
class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)


class SupportAskRequest(StrictModel):
    question: str = Field(min_length=2, max_length=1000)
    order_id: uuid.UUID | None = Field(
        default=None,
        description="Optional order ID. If omitted, the assistant inspects the caller's most recent order.",
    )


class ToolCallTrace(BaseModel):
    tool: str
    arguments: dict[str, Any]
    result: dict[str, Any]


# --- 2. Delay Classification & Ask Response ---
class DelayClassificationOut(BaseModel):
    is_delayed: bool
    reason: DelayReason
    severity: DelaySeverity
    summary: str
    evidence: dict[str, Any] = Field(default_factory=dict)


class SupportAskResponse(BaseModel):
    answer: str
    order_id: str | None = None
    order_status: str | None = None
    eta_seconds: int | None = None
    delay_classification: DelayClassificationOut
    grounded: bool = True
    provider: str
    tool_calls: list[ToolCallTrace]


# --- 3. Ops Delays Feed ---
class OpsDelayItem(BaseModel):
    id: str
    order_id: str
    order_status: str
    reason: DelayReason
    severity: DelaySeverity
    summary: str
    evidence: dict[str, Any]
    created_at: datetime


class OpsDelaysResponse(BaseModel):
    delays: list[OpsDelayItem]
