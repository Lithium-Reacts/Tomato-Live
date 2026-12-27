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
```

- API base URL: `http://localhost:8000`
- OpenAPI / Swagger UI: `http://localhost:8000/docs`
- Run tests: `pytest`

### Live Deployment (Render)

- **API Base URL:** `https://tomato-live-taga.onrender.com`
- **Swagger UI:** `https://tomato-live-taga.onrender.com/docs`
- *Note:* Hosted on Render's Free tier (Singapore region). Inactive web services spin down after ~15 minutes, so the first request after idle time can take ~50 seconds.

---

## Environment Variables (`.env.example`)

| Variable | Default / Example | Purpose |
| :--- | :--- | :--- |
| `DATABASE_URL` | `postgresql+asyncpg://tomato:tomato@localhost:5432/tomato_live` | Async PostgreSQL connection string (`postgres://` / `postgresql://` are auto-converted to `postgresql+asyncpg://` in `app/core/config.py`). |
| `REDIS_URL` | `redis://localhost:6379/0` | Redis connection string for `GEO` index, Pub/Sub, dispatch queue, and rate limiting. |
| `JWT_SECRET` | `change-this-to-a-strong-32-byte-secret` | Signing secret for JWT authentication tokens. Replace in production. |
| `JWT_ALGORITHM` | `HS256` | JWT signing algorithm. |
| `JWT_EXPIRE_MINUTES` | `1440` | Token expiration window in minutes (24 hours). |
| `ENABLE_EVAL_HOOKS` | `true` | Enables `POST /api/eval/actors` for seeding test actors and tokens. |
| `WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | HMAC-SHA256 shared secret for verifying `POST /api/payments/webhook`. |
| `WEBHOOK_TOLERANCE_SECONDS` | `300` | Maximum allowed age/skew of `X-Signature` timestamps. |
| `AUTO_ACCEPT_ON_PAYMENT` | `false` | Automatically accept orders once payment succeeds when `true`. |
| `LLM_PROVIDER` | `auto` | AI support provider selector (`auto`, Gemini, or OpenAI). |
| `GEMINI_API_KEY` | *(empty)* | Google Gemini API key for AI support. |
| `GEMINI_MODEL` | `gemini-2.5-flash` | Gemini model identifier. |
| `OPENAI_API_KEY` | *(empty)* | OpenAI API key for AI support. |
| `OPENAI_MODEL` | `gpt-4o-mini` | OpenAI model identifier. |
| `RATE_LIMIT_ENABLED` | `true` | Toggle Redis sliding-window rate limiting. |
| `RATE_LIMIT_DEFAULT_RPM` | `300` | Default per-minute request limit. |
| `RATE_LIMIT_LOCATION_RPM` | `600` | Per-minute limit for rider location pings. |
| `RATE_LIMIT_WEBHOOK_RPM` | `1000` | Per-minute limit for payment webhooks. |
| `RATE_LIMIT_SUPPORT_RPM` | `30` | Per-minute limit for AI support queries. |

---

## Test Logins & Seeding Actors

No static passwords are committed to the repository. Seed fresh test actors (`rider`, `restaurant`, `customer`) with valid JWT tokens using the eval hook (enabled via `ENABLE_EVAL_HOOKS=true`), or register users via `POST /api/auth/register` and sign in via `POST /api/auth/login`.

```bash
curl -X POST [https://tomato-live-taga.onrender.com/api/eval/actors](https://tomato-live-taga.onrender.com/api/eval/actors) \
  -H "Content-Type: application/json" \
  -d '{
    "riders": 1,
    "restaurants": 1,
    "customers": 1,
    "near": { "lat": 28.6139, "lng": 77.2090 },
    "rider_capacity": 2
  }'
```

Use the returned `token` values in `Authorization: Bearer <token>` (or `?token=<token>` for SSE `/api/orders/:id/track`). In Swagger UI (`/docs`), click **Authorize** and paste the token.

---

## Feature Status

| Area | Status | Notes |
| :--- | :--- | :--- |
| Auth & RBAC (`register`, `login`, `me`, `admin-check`) | Implemented | JWT (`HS256`) with `customer`, `restaurant`, `rider`, and `admin` roles. |
| Eval Actor Seeding (`POST /api/eval/actors`) | Implemented & Verified Live | Returned `201` on Render with seeded actors and valid JWTs. |
| Orders & Idempotency (`POST/GET /api/orders`, `/status`) | Implemented | Enforced via `(customer_id, idempotency_key)` unique constraint and `idempotency_hash`. |
| Async Dispatch & Offers (`app/worker.py`, `/offers`, `/accept`) | Implemented | Partial unique indexes + Lua 30s timeout scheduler; standalone worker runs via Docker Compose. |
| Live Tracking SSE (`GET /api/orders/:id/track`) | Implemented | Redis `GEO`, 60s heartbeat TTL, Pub/Sub fan-out, and `eta_seconds` events. |
| Signed Payment Webhooks (`POST /api/payments/webhook`) | Implemented | HMAC-SHA256 verification, timestamp tolerance, and `processed_webhooks` replay ledger. |
| AI Support & Ops Delay Feed (`/support/ask`, `/ops/delays`) | Implemented | Tool-grounded answers with `ops_delay_classifications` logging; LLM key optional. |
| Redis Sliding-Window Rate Limiting | Implemented | Route-specific RPM limits configurable via environment variables. |

---

## Architecture Documentation

See [`ARCHITECTURE.md`](./ARCHITECTURE.md) for the system diagram, ER diagram, data model constraints, and engineering trade-offs.

---

## AI Usage Log

- **Gemini:** Assisted with deploying the PostgreSQL, Redis (Key Value), and Docker Web Service stack to Render, verifying the live `/docs` and `POST /api/eval/actors` endpoint, generating `ARCHITECTURE.md` from `app/db/models.py`, and completing the missing `README.md` documentation sections.
- All generated documentation and deployment steps were reviewed against the actual repository source code before committing.
