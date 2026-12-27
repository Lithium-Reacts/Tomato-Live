import json
import logging
import re
from typing import Any
import uuid

import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import settings
from app.db.models import DelayReason, DelaySeverity, OrderStatus, User
from app.schemas.support import (
    DelayClassificationOut,
    SupportAskResponse,
    ToolCallTrace,
)
from app.services.support_tools import (
    TOOL_DEFINITIONS,
    execute_support_tool,
    persist_ops_delay_classification,
)

logger = logging.getLogger("tomato.support")

# --- 1. Grounding Prompt & Hallucination Guard ---
SYSTEM_PROMPT = """You are Tomato Live's order support assistant.
STRICT GROUNDING RULES:
1. You MUST call the provided tools to retrieve real order data before answering.
2. NEVER invent, guess, or extrapolate an order status, ETA, or rider location.
3. If an order is not found or inaccessible, clearly state that you could not find that order and do NOT mention any order status.
4. Always cite the exact authoritative status returned by the tool (PLACED, ACCEPTED, READY, PICKED_UP, DELIVERED, or CANCELLED).
5. When the customer asks why their order is late or delayed, call diagnose_order_delay and explain the exact reason concisely and empathetically.
6. Keep answers clear, concise (2-4 sentences), and strictly factual."""

MAX_TOOL_ROUNDS = 4
KNOWN_STATUSES = {s.value for s in OrderStatus}
UUID_PATTERN = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)


def _select_provider() -> str:
    pref = settings.LLM_PROVIDER.lower()
    if pref == "gemini" and settings.GEMINI_API_KEY:
        return "gemini"
    if pref == "openai" and settings.OPENAI_API_KEY:
        return "openai"
    if pref == "auto":
        if settings.GEMINI_API_KEY:
            return "gemini"
        if settings.OPENAI_API_KEY:
            return "openai"
    return "fallback"


def _extract_order_id_hint(question: str, explicit_id: uuid.UUID | None) -> str | None:
    if explicit_id is not None:
        return str(explicit_id)
    match = UUID_PATTERN.search(question)
    return match.group(0) if match else None


def _compose_grounded_answer(
    details: dict[str, Any] | None,
    tracking: dict[str, Any] | None,
    diagnosis: dict[str, Any] | None,
) -> str:
    if not details or not details.get("found"):
        return (
            "I could not find that order in your account. "
            "Please check the order ID and try again."
        )

    status_val = details["status"]
    eta_mins = tracking.get("eta_minutes") if tracking else None
    dist_km = tracking.get("remaining_distance_km") if tracking else None

    parts = [f"Your order ({details['order_id']}) is currently {status_val}."]

    if status_val == "DELIVERED":
        parts.append("It has already been delivered.")
    elif status_val == "CANCELLED":
        reason = details.get("cancellation_reason")
        parts.append(f"It was cancelled{f' ({reason})' if reason else ''}.")
    else:
        if tracking and tracking.get("rider_assigned"):
            if tracking.get("rider_online"):
                if eta_mins is not None:
                    dist_txt = f" ({dist_km} km away)" if dist_km is not None else ""
                    parts.append(
                        f"Your assigned rider is online{dist_txt} with an estimated arrival in about {eta_mins} minutes."
                    )
            else:
                parts.append(
                    "A rider is assigned, though their live location signal is currently offline."
                )
        elif eta_mins is not None:
            parts.append(f"Current estimated delivery time is around {eta_mins} minutes.")

        if diagnosis and diagnosis.get("is_delayed"):
            parts.append(f"Delay cause ({diagnosis['reason']}): {diagnosis['summary']}")
        elif diagnosis and diagnosis.get("summary"):
            parts.append(diagnosis["summary"])

    return " ".join(parts)


def _passes_grounding_guard(
    answer: str,
    authoritative_status: str | None,
    order_found: bool,
) -> bool:
    upper = answer.upper()
    mentioned = {s for s in KNOWN_STATUSES if re.search(rf"\b{s}\b", upper)}

    if not order_found:
        return len(mentioned) == 0

    if authoritative_status and mentioned and authoritative_status not in mentioned:
        return False
    return True


# --- 2. Gemini & OpenAI Tool-Calling Loops ---
async def _run_gemini_loop(
    db: AsyncSession,
    actor: User,
    user_prompt: str,
    traces: list[ToolCallTrace],
) -> str:
    url = (
        f"https://generativelanguage.googleapis.com/v1beta/models/"
        f"{settings.GEMINI_MODEL}:generateContent?key={settings.GEMINI_API_KEY}"
    )
    contents: list[dict[str, Any]] = [
        {"role": "user", "parts": [{"text": user_prompt}]}
    ]
    tools_payload = [{"functionDeclarations": TOOL_DEFINITIONS}]

    async with httpx.AsyncClient(timeout=settings.LLM_TIMEOUT_SECONDS) as client:
        for _ in range(MAX_TOOL_ROUNDS):
            req_body = {
                "systemInstruction": {"parts": [{"text": SYSTEM_PROMPT}]},
                "contents": contents,
                "tools": tools_payload,
                "generationConfig": {"temperature": 0.1},
            }
            resp = await client.post(url, json=req_body)
            resp.raise_for_status()
            data = resp.json()

            candidate = data["candidates"][0]["content"]
            parts = candidate.get("parts", [])
            contents.append({"role": "model", "parts": parts})

            fn_calls = [p["functionCall"] for p in parts if "functionCall" in p]
            if not fn_calls:
                text_parts = [p["text"] for p in parts if "text" in p]
                return "\n".join(text_parts).strip()

            response_parts: list[dict[str, Any]] = []
            for call in fn_calls:
                name = call["name"]
                args = call.get("args", {}) or {}
                result = await execute_support_tool(db, actor, name, args)
                traces.append(ToolCallTrace(tool=name, arguments=args, result=result))
                response_parts.append(
                    {
                        "functionResponse": {
                            "name": name,
                            "response": result,
                        }
                    }
                )
            contents.append({"role": "user", "parts": response_parts})

    return ""


async def _run_openai_loop(
    db: AsyncSession,
    actor: User,
    user_prompt: str,
    traces: list[ToolCallTrace],
) -> str:
    url = "https://api.openai.com/v1/chat/completions"
    headers = {"Authorization": f"Bearer {settings.OPENAI_API_KEY}"}
    openai_tools = [{"type": "function", "function": t} for t in TOOL_DEFINITIONS]
    messages: list[dict[str, Any]] = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": user_prompt},
    ]

    async with httpx.AsyncClient(timeout=settings.LLM_TIMEOUT_SECONDS) as client:
        for _ in range(MAX_TOOL_ROUNDS):
            resp = await client.post(
                url,
                headers=headers,
                json={
                    "model": settings.OPENAI_MODEL,
                    "messages": messages,
                    "tools": openai_tools,
                    "tool_choice": "auto",
                    "temperature": 0.1,
                },
            )
            resp.raise_for_status()
            msg = resp.json()["choices"][0]["message"]
            messages.append(msg)

            tool_calls = msg.get("tool_calls") or []
            if not tool_calls:
                return (msg.get("content") or "").strip()

            for call in tool_calls:
                name = call["function"]["name"]
                raw_args = call["function"].get("arguments") or "{}"
                args = json.loads(raw_args) if isinstance(raw_args, str) else raw_args
                result = await execute_support_tool(db, actor, name, args)
                traces.append(ToolCallTrace(tool=name, arguments=args, result=result))
                messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": call["id"],
                        "content": json.dumps(result),
                    }
                )

    return ""


# --- 3. Public Support Entrypoint ---
async def answer_support_question(
    db: AsyncSession,
    actor: User,
    question: str,
    order_id: uuid.UUID | None = None,
) -> SupportAskResponse:
    traces: list[ToolCallTrace] = []
    hinted_order_id = _extract_order_id_hint(question, order_id)

    prompt_lines = [f"Customer question: {question}"]
    if hinted_order_id:
        prompt_lines.append(f"Order ID context: {hinted_order_id}")
    else:
        prompt_lines.append(
            "No order ID was supplied; call list_customer_orders first to find the customer's latest order."
        )
    user_prompt = "\n".join(prompt_lines)

    provider = _select_provider()
    llm_answer = ""

    if provider in ("gemini", "openai"):
        try:
            if provider == "gemini":
                llm_answer = await _run_gemini_loop(db, actor, user_prompt, traces)
            else:
                llm_answer = await _run_openai_loop(db, actor, user_prompt, traces)
        except Exception:
            logger.exception("LLM provider '%s' failed; using grounded tool fallback", provider)
            provider = "fallback"

    # Guarantee required tools always execute
    resolved_order_id = hinted_order_id
    if resolved_order_id is None:
        listed = next((t.result for t in traces if t.tool == "list_customer_orders"), None)
        if listed is None:
            listed = await execute_support_tool(db, actor, "list_customer_orders", {"limit": 1})
            traces.append(
                ToolCallTrace(tool="list_customer_orders", arguments={"limit": 1}, result=listed)
            )
        if listed.get("orders"):
            resolved_order_id = listed["orders"][0]["order_id"]

    details_res = next(
        (t.result for t in reversed(traces) if t.tool == "get_order_details"), None
    )
    tracking_res = next(
        (t.result for t in reversed(traces) if t.tool == "get_live_tracking"), None
    )
    diagnosis_res = next(
        (t.result for t in reversed(traces) if t.tool == "diagnose_order_delay"), None
    )

    if resolved_order_id:
        if details_res is None:
            details_res = await execute_support_tool(
                db, actor, "get_order_details", {"order_id": resolved_order_id}
            )
            traces.append(
                ToolCallTrace(
                    tool="get_order_details",
                    arguments={"order_id": resolved_order_id},
                    result=details_res,
                )
            )
        if details_res.get("found") and tracking_res is None:
            tracking_res = await execute_support_tool(
                db, actor, "get_live_tracking", {"order_id": resolved_order_id}
            )
            traces.append(
                ToolCallTrace(
                    tool="get_live_tracking",
                    arguments={"order_id": resolved_order_id},
                    result=tracking_res,
                )
            )
        if diagnosis_res is None:
            diagnosis_res = await execute_support_tool(
                db, actor, "diagnose_order_delay", {"order_id": resolved_order_id}
            )
            traces.append(
                ToolCallTrace(
                    tool="diagnose_order_delay",
                    arguments={"order_id": resolved_order_id},
                    result=diagnosis_res,
                )
            )

    order_found = bool(details_res and details_res.get("found"))
    authoritative_status = details_res["status"] if order_found else None
    eta_seconds = (
        tracking_res.get("eta_seconds")
        if (tracking_res and tracking_res.get("found"))
        else None
    )

    if diagnosis_res:
        delay_out = DelayClassificationOut(
            is_delayed=bool(diagnosis_res.get("is_delayed", False)),
            reason=DelayReason(diagnosis_res.get("reason", DelayReason.NONE.value)),
            severity=DelaySeverity(diagnosis_res.get("severity", DelaySeverity.LOW.value)),
            summary=str(diagnosis_res.get("summary", "")),
            evidence=diagnosis_res.get("evidence", {}),
        )
    else:
        delay_out = DelayClassificationOut(
            is_delayed=False,
            reason=DelayReason.ORDER_NOT_FOUND,
            severity=DelaySeverity.LOW,
            summary="No matching order found for this user.",
            evidence={},
        )

    if order_found and resolved_order_id and diagnosis_res:
        await persist_ops_delay_classification(
            db=db,
            order_id=uuid.UUID(resolved_order_id),
            actor=actor,
            question=question,
            diagnosis=diagnosis_res,
        )

    if llm_answer and _passes_grounding_guard(llm_answer, authoritative_status, order_found):
        final_answer = llm_answer
    else:
        final_answer = _compose_grounded_answer(details_res, tracking_res, diagnosis_res)

    return SupportAskResponse(
        answer=final_answer,
        order_id=resolved_order_id if order_found else None,
        order_status=authoritative_status,
        eta_seconds=eta_seconds,
        delay_classification=delay_out,
        grounded=True,
        provider=provider,
        tool_calls=traces,
    )
