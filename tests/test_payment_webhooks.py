import asyncio
from decimal import Decimal
import json
import time
import uuid

from httpx import ASGITransport, AsyncClient
import pytest
from sqlalchemy import func, select

from app.core.config import settings
from app.core.redis import close_redis, init_redis
from app.core.security import create_access_token, hash_password
from app.db.models import (
    Order,
    OrderStatus,
    PaymentStatus,
    ProcessedWebhook,
    User,
    UserRole,
)
from app.db.session import AsyncSessionLocal, Base, engine
from app.main import app
from app.services.payments import compute_webhook_signature


def _sign(
    body_dict: dict, ts: int | None = None, secret: str | None = None
) -> tuple[bytes, str]:
    raw_body = json.dumps(body_dict, separators=(",", ":")).encode("utf-8")
    t = ts if ts is not None else int(time.time())
    sig = compute_webhook_signature(secret or settings.WEBHOOK_SECRET, t, raw_body)
    return raw_body, f"t={t},v1={sig}"


@pytest.fixture(autouse=True)
async def setup_env():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await init_redis()
    yield
    await close_redis()
    await engine.dispose()


async def _seed_order() -> tuple[uuid.UUID, str]:
    pw = hash_password("pass")
    async with AsyncSessionLocal() as db:
        cust = User(
            email=f"cust-{uuid.uuid4().hex[:8]}@t.local",
            name="Cust",
            password_hash=pw,
            role=UserRole.CUSTOMER,
            lat=28.62,
            lng=77.21,
        )
        rest = User(
            email=f"rest-{uuid.uuid4().hex[:8]}@t.local",
            name="Rest",
            password_hash=pw,
            role=UserRole.RESTAURANT,
            lat=28.61,
            lng=77.20,
        )
        db.add_all([cust, rest])
        await db.flush()

        order = Order(
            customer_id=cust.id,
            restaurant_id=rest.id,
            status=OrderStatus.PLACED,
            payment_status=PaymentStatus.PENDING,
            items=[{"name": "Biryani", "quantity": 1, "unit_price": 299.0}],
            total=Decimal("299.00"),
            delivery_lat=28.62,
            delivery_lng=77.21,
        )
        db.add(order)
        await db.commit()
        rest_token = create_access_token(str(rest.id), UserRole.RESTAURANT.value)
        return order.id, rest_token


@pytest.mark.asyncio
async def test_payment_gates_order_acceptance_end_to_end():
    order_id, rest_token = await _seed_order()
    transport = ASGITransport(app=app)

    async with AsyncClient(transport=transport, base_url="http://test") as client:
        pre = await client.post(
            f"/api/orders/{order_id}/status",
            headers={"Authorization": f"Bearer {rest_token}"},
            json={"status": "ACCEPTED"},
        )
        assert pre.status_code == 409
        assert pre.json()["error"]["code"] == "PAYMENT_REQUIRED"

        event_id = f"evt_{uuid.uuid4().hex}"
        raw, sig_header = _sign(
            {
                "id": event_id,
                "type": "payment.succeeded",
                "data": {"order_id": str(order_id), "amount": 299.00},
            }
        )
        wh = await client.post(
            "/api/payments/webhook",
            content=raw,
            headers={"Content-Type": "application/json", "X-Signature": sig_header},
        )
        assert wh.status_code == 200
        body = wh.json()
        assert body["payment_status"] == "PAID"
        assert body["duplicate"] is False

        post = await client.post(
            f"/api/orders/{order_id}/status",
            headers={"Authorization": f"Bearer {rest_token}"},
            json={"status": "ACCEPTED"},
        )
        assert post.status_code == 200
        assert post.json()["status"] == "ACCEPTED"


@pytest.mark.asyncio
async def test_forged_and_tampered_webhooks_rejected():
    order_id, _ = await _seed_order()
    transport = ASGITransport(app=app)

    async with AsyncClient(transport=transport, base_url="http://test") as client:
        payload = {
            "id": f"evt_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": str(order_id), "amount": 299.00},
        }

        raw_bad, bad_sig = _sign(payload, secret="whsec_wrong_secret")
        r1 = await client.post(
            "/api/payments/webhook",
            content=raw_bad,
            headers={"Content-Type": "application/json", "X-Signature": bad_sig},
        )
        assert r1.status_code == 401
        assert r1.json()["error"]["code"] == "INVALID_WEBHOOK_SIGNATURE"

        _, valid_sig = _sign(payload)
        tampered = json.dumps(
            {**payload, "data": {"order_id": str(order_id), "amount": 1.00}}
        ).encode("utf-8")
        r2 = await client.post(
            "/api/payments/webhook",
            content=tampered,
            headers={"Content-Type": "application/json", "X-Signature": valid_sig},
        )
        assert r2.status_code == 401
        assert r2.json()["error"]["code"] == "INVALID_WEBHOOK_SIGNATURE"

        r3 = await client.post(
            "/api/payments/webhook",
            content=raw_bad,
            headers={"Content-Type": "application/json"},
        )
        assert r3.status_code == 401
        assert r3.json()["error"]["code"] == "MISSING_WEBHOOK_SIGNATURE"


@pytest.mark.asyncio
async def test_replayed_old_timestamp_rejected():
    order_id, _ = await _seed_order()
    transport = ASGITransport(app=app)

    old_ts = int(time.time()) - 600
    raw, old_sig = _sign(
        {
            "id": f"evt_{uuid.uuid4().hex}",
            "type": "payment.succeeded",
            "data": {"order_id": str(order_id), "amount": 299.00},
        },
        ts=old_ts,
    )

    async with AsyncClient(transport=transport, base_url="http://test") as client:
        res = await client.post(
            "/api/payments/webhook",
            content=raw,
            headers={"Content-Type": "application/json", "X-Signature": old_sig},
        )
        assert res.status_code == 401
        assert res.json()["error"]["code"] == "WEBHOOK_TIMESTAMP_EXPIRED"


@pytest.mark.asyncio
async def test_duplicate_and_concurrent_event_id_processed_idempotently():
    order_id, _ = await _seed_order()
    transport = ASGITransport(app=app)
    event_id = f"evt_{uuid.uuid4().hex}"
    raw, sig = _sign(
        {
            "id": event_id,
            "type": "payment.succeeded",
            "data": {"order_id": str(order_id), "amount": 299.00},
        }
    )

    async with AsyncClient(transport=transport, base_url="http://test") as client:
        responses = await asyncio.gather(
            *[
                client.post(
                    "/api/payments/webhook",
                    content=raw,
                    headers={"Content-Type": "application/json", "X-Signature": sig},
                )
                for _ in range(5)
            ]
        )

    assert all(r.status_code == 200 for r in responses)
    duplicates = [r.json()["duplicate"] for r in responses]
    assert duplicates.count(False) == 1
    assert duplicates.count(True) == 4

    async with AsyncSessionLocal() as db:
        cnt = (
            await db.execute(
                select(func.count(ProcessedWebhook.event_id)).where(
                    ProcessedWebhook.event_id == event_id
                )
            )
        ).scalar_one()
        assert cnt == 1
