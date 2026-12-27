# Tomato Live — Order Dispatch & Live Tracking Backend

Backend service for high-throughput city food delivery (~50,000 orders/day) with concurrency-safe async dispatch, Redis GEO tracking, SSE live ETA streaming, signed payment webhooks, grounded AI support, and Redis sliding-window rate limiting.

## Architecture
- **Order API & Realtime Gateway (`app/main.py`)**: FastAPI + async SQLAlchemy + SSE streaming (`GET /api/orders/:id/track`)
- **Async Dispatch Worker (`app/worker.py`)**: Standalone worker consuming a Redis dispatch queue + atomic Lua 30-second timeout scheduler (never inside HTTP requests)
- **PostgreSQL**: Strict order state machine, `SELECT ... FOR UPDATE` row locking, partial unique indexes, webhook replay ledger, and ops delay logs
- **Redis**: `GEO` spatial index + 60s TTL online heartbeats, Pub/Sub for SSE fan-out, dispatch queues, and sliding-window rate limits

## API & Realtime Contract
- **OpenAPI Docs**: `GET /docs`
- **Orders**:
  - `POST /api/orders` (honors `Idempotency-Key` header)
  - `GET /api/orders/:id` (JSON includes `id`, `status`, `total`)
  - `POST /api/orders/:id/status`
- **Riders & Dispatch**:
  - `POST /api/riders/:id/location` (5s pings, 60s offline TTL)
  - `GET /api/riders/:id/offers`
  - `POST /api/riders/:id/offers/:offerId/accept`
- **Realtime Tracking (SSE)**:
  - `GET /api/orders/:id/track` (`text/event-stream`, accepts `Authorization: Bearer <jwt>` or `?token=<jwt>`)
  - Emits `snapshot`, `status_update`, `rider_assigned`, `location_update`, and `payment_updated` events with live `eta_seconds`
- **Payments & AI Support**:
  - `POST /api/payments/webhook` (`X-Signature: t=<unix>,v1=<hex HMAC-SHA256>`)
  - `POST /api/support/ask` (tool-grounded status/delay answers + ops delay classification)
  - `GET /api/support/ops/delays` (admin ops feed)
- **Eval Test Hook** (`ENABLE_EVAL_HOOKS=true`):
  - `POST /api/eval/actors`

## Quick Start (Docker Compose)
```bash
cp .env.example .env
docker compose up --build -d
