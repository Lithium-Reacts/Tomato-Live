import json
import time

from app.core.redis import get_redis

# --- 1. Dispatch Queue Keys & Atomic Lua ZSET Pop Script ---
DISPATCH_QUEUE_KEY = "queue:dispatch:orders"
DISPATCH_RETRY_ZSET = "zset:dispatch:retry"
OFFER_TIMEOUT_ZSET = "zset:dispatch:offer_timeouts"

# Atomically pops up to ARGV[2] members with score <= ARGV[1]
_POP_DUE_ZSET_LUA = """
local key = KEYS[1]
local max_score = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local items = redis.call('ZRANGEBYSCORE', key, '-inf', max_score, 'LIMIT', 0, limit)
if #items > 0 then
    redis.call('ZREM', key, unpack(items))
end
return items
"""


# --- 2. Enqueue, Retry & 30-Second Timeout Helpers ---
async def enqueue_dispatch_job(
    order_id: str,
    attempt_round: int = 1,
) -> None:
    r = get_redis()
    payload = json.dumps({"order_id": order_id, "attempt_round": attempt_round})
    await r.rpush(DISPATCH_QUEUE_KEY, payload)


async def schedule_dispatch_retry(
    order_id: str,
    delay_seconds: float,
    attempt_round: int,
) -> None:
    r = get_redis()
    run_at = time.time() + delay_seconds
    member = json.dumps({"order_id": order_id, "attempt_round": attempt_round})
    await r.zadd(DISPATCH_RETRY_ZSET, {member: run_at})


async def schedule_offer_timeout(offer_id: str, expires_at_ts: float) -> None:
    r = get_redis()
    await r.zadd(OFFER_TIMEOUT_ZSET, {offer_id: expires_at_ts})


async def cancel_offer_timeout(offer_id: str) -> None:
    r = get_redis()
    await r.zrem(OFFER_TIMEOUT_ZSET, offer_id)


async def pop_due_timeouts(limit: int = 100) -> list[str]:
    r = get_redis()
    return await r.eval(_POP_DUE_ZSET_LUA, 1, OFFER_TIMEOUT_ZSET, time.time(), limit)


async def pop_due_retries(limit: int = 100) -> list[str]:
    r = get_redis()
    return await r.eval(_POP_DUE_ZSET_LUA, 1, DISPATCH_RETRY_ZSET, time.time(), limit)
