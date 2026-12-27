from datetime import datetime, timedelta, timezone
from decimal import Decimal
import uuid

from httpx import ASGITransport, AsyncClient
import pytest
from sqlalchemy import select

from app.core.redis import close_redis, init_redis
from app.core.security import create_access_token, hash_password
from app.db.models import (
    DelayReason,
    DispatchOffer,
    OfferStatus,
    OpsDelayClassification,
    Order,
    OrderStatus,
    PaymentStatus,
    User,
    UserRole,
)
from app.db.session import AsyncSessionLocal, Base, engine
from app.main import app


@pytest.fixture(autouse=True)
async def setup_env():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await init_redis()
    yield
    await close_redis()
    await engine.dispose()


async def _seed_user(
    role: UserRole, lat: float = 28.6139, lng: float = 77.2090
) -> tuple[uuid.UUID, str]:
    async with AsyncSessionLocal() as db:
        u = User(
            email=f"{role.value}-{uuid.uuid4().hex[:8]}@t.local",
            name=f"Test {role.value.title()}",
            password_hash=hash_password("pass"),
            role=role,
            lat=lat,
            lng=lng,
        )
        db.add(u)
        await db.commit()
        return u.id, create_access_token(str(u.id), role.value)


@pytest.mark.asyncio
async def test_nonexistent_order_never_invents_status():
    _, cust_token = await _seed_user(UserRole.CUSTOMER)
    fake_order_id = str(uuid.uuid4())
    transport = ASGITransport(app=app)

    async with AsyncClient(transport=transport, base_url="http://test") as client:
        res = await client.post(
            "/api/support/ask",
            headers={"Authorization": f"Bearer {cust_token}"},
            json={"order_id": fake_order_id, "question": "Where is my order?"},
        )
        assert res.status_code == 200
        body = res.json()
        assert body["order_status"] is None
        assert body["delay_classification"]["reason"] == DelayReason.ORDER_NOT_FOUND.value
        assert body["grounded"] is True
        for status_word in ("PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED"):
            assert status_word not in body["answer"].upper()


@pytest.mark.asyncio
async def test_customer_cannot_query_another_customers_order():
    cust1_id, _ = await _seed_user(UserRole.CUSTOMER)
    _, cust2_token = await _seed_user(UserRole.CUSTOMER)
    rest_id, _ = await _seed_user(UserRole.RESTAURANT)

    async with AsyncSessionLocal() as db:
        order = Order(
            customer_id=cust1_id,
            restaurant_id=rest_id,
            status=OrderStatus.PICKED_UP,
            payment_status=PaymentStatus.PAID,
            items=[{"name": "Pizza", "quantity": 1, "unit_price": 400.0}],
            total=Decimal("400.00"),
            delivery_lat=28.62,
            delivery_lng=77.22,
        )
        db.add(order)
        await db.commit()
        order_id = order.id

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        res = await client.post(
            "/api/support/ask",
            headers={"Authorization": f"Bearer {cust2_token}"},
            json={"order_id": str(order_id), "question": "Where is my order?"},
        )
        assert res.status_code == 200
        body = res.json()
        assert body["order_status"] is None
        assert "PICKED_UP" not in body["answer"].upper()


@pytest.mark.asyncio
async def test_classifies_restaurant_prep_delay_and_persists_for_ops():
    cust_id, cust_token = await _seed_user(UserRole.CUSTOMER)
    rest_id, _ = await _seed_user(UserRole.RESTAURANT)
    _, admin_token = await _seed_user(UserRole.ADMIN)

    past = datetime.now(timezone.utc) - timedelta(minutes=25)
    async with AsyncSessionLocal() as db:
        order = Order(
            customer_id=cust_id,
            restaurant_id=rest_id,
            status=OrderStatus.ACCEPTED,
            payment_status=PaymentStatus.PAID,
            items=[{"name": "Thali", "quantity": 1, "unit_price": 250.0}],
            total=Decimal("250.00"),
            delivery_lat=28.62,
            delivery_lng=77.22,
            placed_at=past - timedelta(minutes=2),
            accepted_at=past,
        )
        db.add(order)
        await db.commit()
        order_id = order.id

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        res = await client.post(
            "/api/support/ask",
            headers={"Authorization": f"Bearer {cust_token}"},
            json={"order_id": str(order_id), "question": "Why is my order late?"},
        )
        assert res.status_code == 200
        body = res.json()
        assert body["order_status"] == "ACCEPTED"
        assert body["delay_classification"]["is_delayed"] is True
        assert (
            body["delay_classification"]["reason"]
            == DelayReason.RESTAURANT_PREP_DELAY.value
        )
        assert any(tc["tool"] == "diagnose_order_delay" for tc in body["tool_calls"])

        ops_res = await client.get(
            "/api/support/ops/delays?reason=RESTAURANT_PREP_DELAY",
            headers={"Authorization": f"Bearer {admin_token}"},
        )
        assert ops_res.status_code == 200
        assert any(d["order_id"] == str(order_id) for d in ops_res.json()["delays"])


@pytest.mark.asyncio
async def test_classifies_no_rider_available_when_offers_expired():
    cust_id, cust_token = await _seed_user(UserRole.CUSTOMER)
    rest_id, _ = await _seed_user(UserRole.RESTAURANT)
    rider_id, _ = await _seed_user(UserRole.RIDER)

    past = datetime.now(timezone.utc) - timedelta(minutes=6)
    async with AsyncSessionLocal() as db:
        order = Order(
            customer_id=cust_id,
            restaurant_id=rest_id,
            status=OrderStatus.READY,
            payment_status=PaymentStatus.PAID,
            items=[{"name": "Momos", "quantity": 1, "unit_price": 140.0}],
            total=Decimal("140.00"),
            delivery_lat=28.62,
            delivery_lng=77.22,
            placed_at=past - timedelta(minutes=10),
            ready_at=past,
        )
        db.add(order)
        await db.flush()

        db.add(
            DispatchOffer(
                order_id=order.id,
                rider_id=rider_id,
                status=OfferStatus.EXPIRED,
                expires_at=past + timedelta(seconds=30),
                responded_at=past + timedelta(seconds=30),
            )
        )
        await db.commit()
        order_id = order.id

    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as client:
        res = await client.post(
            "/api/support/ask",
            headers={"Authorization": f"Bearer {cust_token}"},
            json={"order_id": str(order_id), "question": "Why is it taking so long?"},
        )
        assert res.status_code == 200
        body = res.json()
        assert body["order_status"] == "READY"
        assert (
            body["delay_classification"]["reason"]
            == DelayReason.NO_RIDER_AVAILABLE.value
        )

    async with AsyncSessionLocal() as db:
        saved = (
            await db.execute(
                select(OpsDelayClassification).where(
                    OpsDelayClassification.order_id == order_id
                )
            )
        ).scalar_one_or_none()
        assert saved is not None
        assert saved.reason == DelayReason.NO_RIDER_AVAILABLE
