import argparse
import asyncio
from collections import defaultdict
import hashlib
import hmac
import json
import random
import time
import uuid

import httpx


# --- 1. Webhook Signing Helper ---
def sign_webhook(secret: str, payload: dict) -> tuple[bytes, str]:
    raw_body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    ts = int(time.time())
    sig = hmac.new(
        secret.encode("utf-8"),
        f"{ts}.".encode("utf-8") + raw_body,
        hashlib.sha256,
    ).hexdigest()
    return raw_body, f"t={ts},v1={sig}"


# --- 2. 200-Order / 100-Rider End-to-End Load Simulation ---
async def run_simulation(
    base_url: str,
    num_orders: int,
    num_riders: int,
    num_restaurants: int,
    num_customers: int,
    rider_capacity: int,
    webhook_secret: str,
) -> None:
    center_lat, center_lng = 28.6139, 77.2090
    started_at = time.perf_counter()

    limits = httpx.Limits(max_connections=200, max_keepalive_connections=100)
    async with httpx.AsyncClient(base_url=base_url, timeout=30.0, limits=limits) as client:
        print(
            f"[1/4] Seeding {num_riders} riders, {num_restaurants} restaurants, "
            f"{num_customers} customers..."
        )
        seed_resp = await client.post(
            "/api/eval/actors",
            json={
                "riders": num_riders,
                "restaurants": num_restaurants,
                "customers": num_customers,
                "near": {"lat": center_lat, "lng": center_lng},
                "rider_capacity": rider_capacity,
            },
        )
        seed_resp.raise_for_status()
        actors = seed_resp.json()
        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]

        stop_riders = asyncio.Event()
        order_assignments: dict[str, set[str]] = defaultdict(set)
        rider_active_load: dict[str, int] = defaultdict(int)
        rider_peak_load: dict[str, int] = defaultdict(int)
        stats = defaultdict(int)

        rider_pos = {
            r["id"]: [
                center_lat + random.uniform(-0.02, 0.02),
                center_lng + random.uniform(-0.02, 0.02),
            ]
            for r in riders
        }

        async def rider_agent(rider: dict) -> None:
            rid = rider["id"]
            headers = {"Authorization": f"Bearer {rider['token']}"}
            active_orders: dict[str, int] = {}
            last_ping = 0.0

            while not stop_riders.is_set() or active_orders:
                now = time.monotonic()

                # High-frequency GPS ping every 5 seconds
                if now - last_ping >= 5.0 or last_ping == 0.0:
                    rider_pos[rid][0] += random.uniform(-0.001, 0.001)
                    rider_pos[rid][1] += random.uniform(-0.001, 0.001)
                    resp = await client.post(
                        f"/api/riders/{rid}/location",
                        headers=headers,
                        json={
                            "lat": round(rider_pos[rid][0], 6),
                            "lng": round(rider_pos[rid][1], 6),
                        },
                    )
                    if resp.status_code == 200:
                        stats["location_pings"] += 1
                    last_ping = now

                # Poll pending offers & accept
                if not stop_riders.is_set():
                    off_resp = await client.get(f"/api/riders/{rid}/offers", headers=headers)
                    if off_resp.status_code == 200:
                        for offer in off_resp.json().get("offers", []):
                            acc = await client.post(
                                f"/api/riders/{rid}/offers/{offer['offer_id']}/accept",
                                headers=headers,
                            )
                            if acc.status_code == 200:
                                oid = offer["order_id"]
                                order_assignments[oid].add(rid)
                                rider_active_load[rid] += 1
                                rider_peak_load[rid] = max(
                                    rider_peak_load[rid], rider_active_load[rid]
                                )
                                stats["offers_accepted"] += 1

                                pu = await client.post(
                                    f"/api/orders/{oid}/status",
                                    headers=headers,
                                    json={"status": "PICKED_UP"},
                                )
                                if pu.status_code == 200:
                                    stats["orders_picked_up"] += 1
                                    active_orders[oid] = random.randint(2, 4)

                # Advance active deliveries
                completed: list[str] = []
                for oid in list(active_orders.keys()):
                    active_orders[oid] -= 1
                    if active_orders[oid] <= 0:
                        dlv = await client.post(
                            f"/api/orders/{oid}/status",
                            headers=headers,
                            json={"status": "DELIVERED"},
                        )
                        if dlv.status_code == 200:
                            stats["orders_delivered"] += 1
                            rider_active_load[rid] -= 1
                            completed.append(oid)
                for oid in completed:
                    active_orders.pop(oid, None)

                await asyncio.sleep(1.0)

        print(f"[2/4] Starting {num_riders} moving rider agents...")
        rider_tasks = [asyncio.create_task(rider_agent(r)) for r in riders]
        await asyncio.sleep(2.5)

        sem = asyncio.Semaphore(25)

        async def create_and_ready_order(idx: int) -> str | None:
            async with sem:
                cust = random.choice(customers)
                rest = random.choice(restaurants)
                cust_headers = {
                    "Authorization": f"Bearer {cust['token']}",
                    "Idempotency-Key": f"sim-order-{idx}-{uuid.uuid4().hex[:8]}",
                }
                rest_headers = {"Authorization": f"Bearer {rest['token']}"}

                create_resp = await client.post(
                    "/api/orders",
                    headers=cust_headers,
                    json={
                        "restaurant_id": rest["id"],
                        "items": [
                            {"name": "Combo Meal", "quantity": 1, "unit_price": 250.00}
                        ],
                        "delivery_lat": round(center_lat + random.uniform(-0.02, 0.02), 6),
                        "delivery_lng": round(center_lng + random.uniform(-0.02, 0.02), 6),
                    },
                )
                if create_resp.status_code not in (200, 201):
                    stats["order_create_errors"] += 1
                    return None
                order_id = create_resp.json()["id"]
                stats["orders_placed"] += 1

                raw_body, sig = sign_webhook(
                    webhook_secret,
                    {
                        "id": f"evt_sim_{uuid.uuid4().hex}",
                        "type": "payment.succeeded",
                        "data": {"order_id": order_id, "amount": 250.00},
                    },
                )
                wh_resp = await client.post(
                    "/api/payments/webhook",
                    content=raw_body,
                    headers={"Content-Type": "application/json", "X-Signature": sig},
                )
                if wh_resp.status_code != 200:
                    stats["payment_errors"] += 1
                    return None
                stats["orders_paid"] += 1

                for next_status in ("ACCEPTED", "READY"):
                    st_resp = await client.post(
                        f"/api/orders/{order_id}/status",
                        headers=rest_headers,
                        json={"status": next_status},
                    )
                    if st_resp.status_code != 200:
                        stats["status_errors"] += 1
                        return None
                stats["orders_ready"] += 1
                return order_id

        print(f"[3/4] Firing {num_orders} orders through PLACED -> PAID -> ACCEPTED -> READY...")
        order_ids = [
            oid
            for oid in await asyncio.gather(
                *[create_and_ready_order(i) for i in range(num_orders)]
            )
            if oid is not None
        ]

        print("[4/4] Waiting for dispatch worker & riders to deliver all orders...")
        deadline = time.monotonic() + 120.0
        while stats["orders_delivered"] < len(order_ids) and time.monotonic() < deadline:
            print(
                f"    Progress: ready={stats['orders_ready']} | "
                f"assigned={stats['offers_accepted']} | "
                f"delivered={stats['orders_delivered']}/{len(order_ids)} | "
                f"pings={stats['location_pings']}"
            )
            await asyncio.sleep(3.0)

        stop_riders.set()
        await asyncio.gather(*rider_tasks, return_exceptions=True)

        elapsed = time.perf_counter() - started_at
        double_assigned = [oid for oid, rset in order_assignments.items() if len(rset) > 1]
        over_capacity = [rid for rid, peak in rider_peak_load.items() if peak > rider_capacity]

        print("\n================ SIMULATION REPORT ================")
        print(f"Elapsed time         : {elapsed:.1f}s")
        print(f"Orders placed        : {stats['orders_placed']} / {num_orders}")
        print(f"Orders paid          : {stats['orders_paid']}")
        print(f"Orders ready         : {stats['orders_ready']}")
        print(f"Offers accepted      : {stats['offers_accepted']}")
        print(f"Orders picked up     : {stats['orders_picked_up']}")
        print(f"Orders delivered     : {stats['orders_delivered']}")
        print(f"Location pings sent  : {stats['location_pings']}")
        print(f"Double assignments   : {len(double_assigned)}  (MUST BE 0)")
        print(f"Capacity violations  : {len(over_capacity)}  (MUST BE 0)")
        print("===================================================")

        assert len(double_assigned) == 0, f"Double assignments found: {double_assigned}"
        assert len(over_capacity) == 0, f"Capacity violations found: {over_capacity}"


# --- 3. CLI Entrypoint ---
def main() -> None:
    parser = argparse.ArgumentParser(description="Tomato Live 200-order / 100-rider simulator")
    parser.add_argument("--base-url", default="http://localhost:8000")
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--restaurants", type=int, default=10)
    parser.add_argument("--customers", type=int, default=50)
    parser.add_argument("--capacity", type=int, default=2)
    parser.add_argument("--webhook-secret", default="whsec_aiopen_r2_test")
    args = parser.parse_args()

    asyncio.run(
        run_simulation(
            base_url=args.base_url,
            num_orders=args.orders,
            num_riders=args.riders,
            num_restaurants=args.restaurants,
            num_customers=args.customers,
            rider_capacity=args.capacity,
            webhook_secret=args.webhook_secret,
        )
    )


if __name__ == "__main__":
    main()
