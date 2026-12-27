import asyncio
from datetime import datetime, timezone
import json
import logging
import signal
import uuid

from sqlalchemy import select

from app.core.dispatch_queue import (
    DISPATCH_QUEUE_KEY,
    enqueue_dispatch_job,
    pop_due_retries,
    pop_due_timeouts,
)
from app.core.redis import close_redis, get_redis, init_redis
from app.db import models as _models  # noqa: F401 - ensures all tables register on Base.metadata
from app.db.models import DispatchOffer, OfferStatus
from app.db.session import AsyncSessionLocal, Base, engine
from app.services.dispatch import dispatch_order, expire_offer_if_pending

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("tomato.worker")

WORKER_CONCURRENCY = 12


# --- 1. Async Dispatch Queue Consumer Pool ---
async def dispatch_consumer(worker_idx: int, stop_event: asyncio.Event) -> None:
    r = get_redis()
    logger.info("Consumer #%d listening on %s", worker_idx, DISPATCH_QUEUE_KEY)

    while not stop_event.is_set():
        try:
            item = await r.blpop(DISPATCH_QUEUE_KEY, timeout=1)
            if item is None:
                continue

            _, raw = item
            payload = json.loads(raw)
            order_id = uuid.UUID(payload["order_id"])
            attempt_round = int(payload.get("attempt_round", 1))

            async with AsyncSessionLocal() as db:
                await dispatch_order(
                    db=db,
                    order_id=order_id,
                    attempt_round=attempt_round,
                )
        except asyncio.CancelledError:
            break
        except Exception:
            logger.exception("Consumer #%d error", worker_idx)
            await asyncio.sleep(0.25)


# --- 2. 30-Second Offer Timeout & Delayed Retry Scheduler ---
async def timeout_and_retry_loop(stop_event: asyncio.Event) -> None:
    logger.info("Timeout & retry loop started")

    while not stop_event.is_set():
        try:
            expired_offer_ids = await pop_due_timeouts(limit=100)
            for offer_id_str in expired_offer_ids:
                async with AsyncSessionLocal() as db:
                    await expire_offer_if_pending(db, uuid.UUID(offer_id_str))

            due_retries = await pop_due_retries(limit=100)
            for raw_member in due_retries:
                data = json.loads(raw_member)
                await enqueue_dispatch_job(
                    order_id=data["order_id"],
                    attempt_round=int(data.get("attempt_round", 1)),
                )

            await asyncio.sleep(0.25)
        except asyncio.CancelledError:
            break
        except Exception:
            logger.exception("Timeout/retry loop error")
            await asyncio.sleep(0.5)


# --- 3. Crash-Recovery DB Reconciliation Sweeper ---
async def reconciliation_sweeper(stop_event: asyncio.Event) -> None:
    logger.info("DB reconciliation sweeper started")

    while not stop_event.is_set():
        try:
            now = datetime.now(timezone.utc)
            async with AsyncSessionLocal() as db:
                res = await db.execute(
                    select(DispatchOffer.id)
                    .where(
                        DispatchOffer.status == OfferStatus.PENDING,
                        DispatchOffer.expires_at <= now,
                    )
                    .limit(100)
                )
                stale_ids = list(res.scalars().all())

            for oid in stale_ids:
                async with AsyncSessionLocal() as db:
                    await expire_offer_if_pending(db, oid)

            await asyncio.sleep(10.0)
        except asyncio.CancelledError:
            break
        except Exception:
            logger.exception("Reconciliation sweeper error")
            await asyncio.sleep(5.0)


# --- 4. Standalone Worker Entrypoint ---
async def main() -> None:
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

    await init_redis()
    stop_event = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass  # Windows event loop

    tasks = [
        asyncio.create_task(dispatch_consumer(i, stop_event))
        for i in range(WORKER_CONCURRENCY)
    ]
    tasks.append(asyncio.create_task(timeout_and_retry_loop(stop_event)))
    tasks.append(asyncio.create_task(reconciliation_sweeper(stop_event)))

    logger.info("Tomato Live async dispatch worker running (%d consumers)", WORKER_CONCURRENCY)
    try:
        await stop_event.wait()
    except KeyboardInterrupt:
        stop_event.set()
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await close_redis()
        await engine.dispose()
        logger.info("Worker stopped cleanly.")


if __name__ == "__main__":
    asyncio.run(main())
