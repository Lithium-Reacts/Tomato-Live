import asyncio
from decimal import Decimal
import json
import uuid

import pytest

from app.core.redis import cache_rider_active_order, close_redis, init_redis
from app.core.security import hash_password
from app.db.models import Order, OrderStatus, PaymentStatus, User, UserRole
from app.db.session import AsyncSessionLocal, Base, engine
from app.services.geo import record_rider_location
from app.services.orders import transition_order_status
from app.services.tracking import build_tracking_snapshot, order_sse_event_stream


class _FakeRequest:
    async def is_disconnected(self) -> bool:
        return False


@pytest.mark.asyncio
async def test_sse_receives_live_location_decreasing_eta_and_closes_on_delivery():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await init_redis()

    try:
        pw = hash_password("pass")
        async with AsyncSessionLocal() as db:
            cust = User(
                email=f"c-{uuid.uuid4().hex[:8]}@t.local",
                name="Customer",
                password_hash=pw,
                role=UserRole.CUSTOMER,
                lat=28.6300,
                lng=77.2200,
            )
            rest = User(
                email=f"r-{uuid.uuid4().hex[:8]}@t.local",
                name="Restaurant",
                password_hash=pw,
                role=UserRole.RESTAURANT,
                lat=28.6100,
                lng=77.2000,
            )
            rider = User(
                email=f"d-{uuid.uuid4().hex[:8]}@t.local",
                name="Rider",
                password_hash=pw,
                role=UserRole.RIDER,
                capacity=2,
                active_orders_count=1,
            )
            db.add_all([cust, rest, rider])
            await db.flush()

            order = Order(
                customer_id=cust.id,
                restaurant_id=rest.id,
                rider_id=rider.id,
                status=OrderStatus.PICKED_UP,
                payment_status=PaymentStatus.PAID,
                items=[{"name": "Dosa", "quantity": 1, "unit_price": 120.0}],
                total=Decimal("120.00"),
                delivery_lat=28.6300,
                delivery_lng=77.2200,
            )
            db.add(order)
            await db.commit()
            order_id, rider_id = order.id, rider.id

        await cache_rider_active_order(
            rider_id=str(rider_id),
            order_id=str(order_id),
            status="PICKED_UP",
            restaurant_lat=28.6100,
            restaurant_lng=77.2000,
            delivery_lat=28.6300,
            delivery_lng=77.2200,
        )
        await record_rider_location(str(rider_id), lat=28.6120, lng=77.2020)

        async with AsyncSessionLocal() as db:
            snapshot = await build_tracking_snapshot(db, order_id, cust)

        received: list[dict] = []

        async def consume_sse():
            async for chunk in order_sse_event_stream(_FakeRequest(), order_id, snapshot):
                if chunk.startswith(":"):
                    continue
                for line in chunk.splitlines():
                    if line.startswith("data: "):
                        received.append(json.loads(line[len("data: "):]))

        consumer_task = asyncio.create_task(consume_sse())
        await asyncio.sleep(0.15)

        await record_rider_location(str(rider_id), lat=28.6200, lng=77.2100)
        await asyncio.sleep(0.1)
        await record_rider_location(str(rider_id), lat=28.6270, lng=77.2170)
        await asyncio.sleep(0.1)
        async with AsyncSessionLocal() as db:
            await transition_order_status(db, order_id, OrderStatus.DELIVERED, rider)

        await asyncio.wait_for(consumer_task, timeout=3.0)

        types = [e["type"] for e in received]
        assert types[0] == "snapshot"
        assert "location_update" in types
        assert received[-1]["status"] == "DELIVERED"
        assert received[-1]["eta_seconds"] == 0

        loc_events = [e for e in received if e["type"] == "location_update"]
        assert len(loc_events) == 2
        assert loc_events[1]["eta_seconds"] < loc_events[0]["eta_seconds"]
    finally:
        await close_redis()
        await engine.dispose()
