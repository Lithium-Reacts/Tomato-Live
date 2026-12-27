import asyncio
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import uuid

import pytest
from sqlalchemy import func, select

from app.core.exceptions import AppError
from app.core.redis import close_redis, init_redis
from app.core.security import hash_password
from app.db.models import (
    DispatchOffer,
    OfferStatus,
    Order,
    OrderStatus,
    PaymentStatus,
    User,
    UserRole,
)
from app.db.session import AsyncSessionLocal, Base, engine
from app.services.dispatch import accept_dispatch_offer, dispatch_order
from app.services.geo import record_rider_location


@pytest.fixture(autouse=True)
async def setup_env():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await init_redis()
    yield
    await close_redis()
    await engine.dispose()


async def _seed_actors(num_riders: int = 2, capacity: int = 1):
    pw = hash_password("testpass")
    async with AsyncSessionLocal() as db:
        customer = User(
            email=f"c-{uuid.uuid4().hex[:8]}@test.local",
            name="Cust",
            password_hash=pw,
            role=UserRole.CUSTOMER,
            lat=28.615,
            lng=77.210,
        )
        restaurant = User(
            email=f"r-{uuid.uuid4().hex[:8]}@test.local",
            name="Rest",
            password_hash=pw,
            role=UserRole.RESTAURANT,
            lat=28.6139,
            lng=77.2090,
        )
        riders = [
            User(
                email=f"rider-{i}-{uuid.uuid4().hex[:8]}@test.local",
                name=f"Rider {i}",
                password_hash=pw,
                role=UserRole.RIDER,
                capacity=capacity,
            )
            for i in range(num_riders)
        ]
        db.add_all([customer, restaurant, *riders])
        await db.commit()
        return customer.id, restaurant.id, [r.id for r in riders]


async def _create_ready_order(customer_id: uuid.UUID, restaurant_id: uuid.UUID) -> uuid.UUID:
    async with AsyncSessionLocal() as db:
        order = Order(
            customer_id=customer_id,
            restaurant_id=restaurant_id,
            status=OrderStatus.READY,
            payment_status=PaymentStatus.PAID,
            items=[{"name": "Burger", "quantity": 1, "unit_price": 150.0}],
            total=Decimal("150.00"),
            delivery_lat=28.620,
            delivery_lng=77.215,
            ready_at=datetime.now(timezone.utc),
        )
        db.add(order)
        await db.commit()
        return order.id


@pytest.mark.asyncio
async def test_concurrent_accept_same_offer_only_succeeds_once():
    cust_id, rest_id, [rider_id] = await _seed_actors(num_riders=1, capacity=2)
    await record_rider_location(str(rider_id), lat=28.6140, lng=77.2091)
    order_id = await _create_ready_order(cust_id, rest_id)

    async with AsyncSessionLocal() as db:
        offer = await dispatch_order(db, order_id)
    assert offer is not None

    async def try_accept():
        async with AsyncSessionLocal() as db:
            try:
                await accept_dispatch_offer(db, rider_id, offer.id)
                return "OK"
            except AppError as e:
                return e.code

    results = await asyncio.gather(*[try_accept() for _ in range(10)])
    assert results.count("OK") == 1
    assert all(r in ("OK", "OFFER_NOT_PENDING", "ORDER_ALREADY_ASSIGNED") for r in results)


@pytest.mark.asyncio
async def test_rider_capacity_never_exceeded_under_parallel_accepts():
    cust_id, rest_id, [rider_id] = await _seed_actors(num_riders=1, capacity=1)
    order1_id = await _create_ready_order(cust_id, rest_id)
    order2_id = await _create_ready_order(cust_id, rest_id)

    now = datetime.now(timezone.utc)
    async with AsyncSessionLocal() as db:
        o1 = DispatchOffer(
            order_id=order1_id,
            rider_id=rider_id,
            status=OfferStatus.PENDING,
            expires_at=now + timedelta(seconds=30),
        )
        o2 = DispatchOffer(
            order_id=order2_id,
            rider_id=rider_id,
            status=OfferStatus.PENDING,
            expires_at=now + timedelta(seconds=30),
        )
        db.add_all([o1, o2])
        await db.commit()
        offer1_id, offer2_id = o1.id, o2.id

    async def try_accept(oid):
        async with AsyncSessionLocal() as db:
            try:
                await accept_dispatch_offer(db, rider_id, oid)
                return "OK"
            except AppError as e:
                return e.code

    res = await asyncio.gather(try_accept(offer1_id), try_accept(offer2_id))
    assert res.count("OK") == 1
    assert "RIDER_AT_CAPACITY" in res

    async with AsyncSessionLocal() as db:
        rider = (await db.execute(select(User).where(User.id == rider_id))).scalar_one()
        assert rider.active_orders_count == 1


@pytest.mark.asyncio
async def test_late_accept_after_timeout_moves_to_next_nearest_rider():
    cust_id, rest_id, [rider1_id, rider2_id] = await _seed_actors(num_riders=2, capacity=2)
    await record_rider_location(str(rider1_id), lat=28.6140, lng=77.2091)
    await record_rider_location(str(rider2_id), lat=28.6180, lng=77.2130)
    order_id = await _create_ready_order(cust_id, rest_id)

    async with AsyncSessionLocal() as db:
        offer1 = await dispatch_order(db, order_id)
    assert offer1 is not None and offer1.rider_id == rider1_id

    async with AsyncSessionLocal() as db:
        row = (
            await db.execute(select(DispatchOffer).where(DispatchOffer.id == offer1.id))
        ).scalar_one()
        row.expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
        await db.commit()

    async with AsyncSessionLocal() as db:
        with pytest.raises(AppError) as exc_info:
            await accept_dispatch_offer(db, rider1_id, offer1.id)
        assert exc_info.value.status_code == 409
        assert exc_info.value.code == "OFFER_EXPIRED"

    async with AsyncSessionLocal() as db:
        offer2 = await dispatch_order(db, order_id)
    assert offer2 is not None and offer2.rider_id == rider2_id


@pytest.mark.asyncio
async def test_parallel_burst_dispatch_zero_double_assignments():
    cust_id, rest_id, rider_ids = await _seed_actors(num_riders=10, capacity=2)
    for i, rid in enumerate(rider_ids):
        await record_rider_location(str(rid), lat=28.6139 + i * 0.0005, lng=77.2090)

    order_ids = [await _create_ready_order(cust_id, rest_id) for _ in range(20)]

    async def dispatch_and_accept(oid):
        async with AsyncSessionLocal() as db:
            offer = await dispatch_order(db, oid)
        if offer is None:
            return False
        async with AsyncSessionLocal() as db:
            await accept_dispatch_offer(db, offer.rider_id, offer.id)
        return True

    outcomes = await asyncio.gather(*[dispatch_and_accept(oid) for oid in order_ids])
    assert all(outcomes)

    async with AsyncSessionLocal() as db:
        dup_check = await db.execute(
            select(DispatchOffer.order_id, func.count(DispatchOffer.id))
            .where(
                DispatchOffer.order_id.in_(order_ids),
                DispatchOffer.status == OfferStatus.ACCEPTED,
            )
            .group_by(DispatchOffer.order_id)
        )
        counts = dict(dup_check.all())
        assert len(counts) == 20
        assert all(c == 1 for c in counts.values())

        riders = (
            await db.execute(select(User).where(User.id.in_(rider_ids)))
        ).scalars().all()
        assert all(r.active_orders_count <= r.capacity for r in riders)
        assert sum(r.active_orders_count for r in riders) == 20
