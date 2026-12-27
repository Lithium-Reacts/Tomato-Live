# Tomato Live — Architecture

Real-time food order dispatch and live tracking backend built with **FastAPI**, **async SQLAlchemy + PostgreSQL (`asyncpg`)**, **Redis**, and **Docker**.

**Live Base URL:** `https://tomato-live-taga.onrender.com`  
**Interactive API Docs:** `https://tomato-live-taga.onrender.com/docs`

---

## 1. System Architecture Diagram

```mermaid
flowchart LR
    C["Clients / Eval Grader"]
    PG[("PostgreSQL (asyncpg)")]
    R[("Redis (GEO / PubSub / Queue / Rate Limit)")]
    LLM["LLM Provider (Gemini / OpenAI)"]
    PAY["Payment Provider Webhook"]

    subgraph APP["Application Services"]
        API["Order API & SSE Gateway (app/main.py)"]
        W["Async Dispatch Worker (app/worker.py)"]
    end

    C -->|"REST + JWT / SSE ?token="| API
    PAY -->|"POST /api/payments/webhook (HMAC-SHA256)"| API
    API -->|"Row locks, ACID state, replay ledger"| PG
    API -->|"GEO pings, TTL heartbeats, rate limits, enqueue"| R
    API -->|"Tool-grounded status & delay queries"| LLM
    R -->|"Redis dispatch queue + Lua 30s timeout scheduler"| W
    W -->|"SELECT ... FOR UPDATE & dispatch_offers"| PG
    W -->|"Publish status_update / rider_assigned"| R
    R -->|"Pub/Sub fan-out"| API
    API -->|"SSE text/event-stream"| C
```

### Core Components

| Component | Path | Responsibility |
| :--- | :--- | :--- |
| Order API & SSE Gateway | `app/main.py` | FastAPI HTTP endpoints, JWT RBAC (`customer`, `restaurant`, `rider`, `admin`), HMAC webhook ingestion, and SSE live tracking (`GET /api/orders/:id/track`). |
| Async Dispatch Worker | `app/worker.py` | Background worker consuming the Redis dispatch queue and handling 30-second offer timeouts outside HTTP request handlers. |
| Configuration | `app/core/config.py` | Pydantic settings loading `.env`, delay thresholds, rate limits, and normalizing `postgres://` / `postgresql://` URLs to `postgresql+asyncpg://`. |
| Auth & Rate Limiting | `app/core/security.py`, `app/core/rate_limit.py` | JWT creation/verification (`HS256`) and Redis sliding-window rate limiting per route group. |
| Redis & Queue Layer | `app/core/redis.py`, `app/core/dispatch_queue.py` | Redis `GEO` spatial index, 60s rider online TTL heartbeats, Pub/Sub fan-out, and dispatch queue + Lua timeout scheduling. |
| Domain Services | `app/services/` | Payment webhook verification (`payments.py`), live tracking/SSE (`tracking.py`), and tool-grounded AI support (`support_agent.py`, `support_tools.py`). |
| Eval Hooks | `app/routers/eval_hooks.py` | Env-flag gated actor seeding (`POST /api/eval/actors`, enabled via `ENABLE_EVAL_HOOKS=true`). |

---

## 2. Order & Dispatch Flow

1. **Order Placement:** `POST /api/orders` checks the optional `Idempotency-Key` header against `(customer_id, idempotency_key)` and stores `idempotency_hash` to reject conflicting replays.
2. **Payment Verification:** `POST /api/payments/webhook` validates the `X-Signature: t=<unix>,v1=<hex HMAC-SHA256>` header within `WEBHOOK_TOLERANCE_SECONDS` (default `300s`) and records `event_id` in `processed_webhooks` before updating `payment_status`.
3. **Rider Heartbeats & Dispatch:** Riders ping `POST /api/riders/:id/location` (~5s cadence), updating Redis `GEO` coordinates with a 60s TTL. Jobs are enqueued to Redis for `app/worker.py`, which creates `dispatch_offers` rows using an atomic Lua 30-second timeout scheduler.
4. **Atomic Acceptance:** `POST /api/riders/:id/offers/:offerId/accept` transitions the offer and order under PostgreSQL row locks (`SELECT ... FOR UPDATE`), enforcing rider capacity (`active_orders_count <= capacity`) and partial unique indexes.
5. **Live Tracking (SSE):** `GET /api/orders/:id/track` streams `snapshot`, `status_update`, `rider_assigned`, `location_update`, and `payment_updated` events with live `eta_seconds` via Redis Pub/Sub.
6. **AI Support & Ops Feed:** `POST /api/support/ask` grounds answers in real order data, classifies delays (`DelayReason`, `DelaySeverity`), and persists structured evidence to `ops_delay_classifications` for `GET /api/support/ops/delays`.

---

## 3. Data Model

### Entity-Relationship Diagram

```mermaid
erDiagram
    USERS ||--o{ ORDERS : "places_as_customer"
    USERS ||--o{ ORDERS : "fulfills_as_restaurant"
    USERS |o--o{ ORDERS : "delivers_as_rider"
    ORDERS ||--o{ ORDER_STATUS_HISTORY : "records"
    USERS ||--o{ ORDER_STATUS_HISTORY : "changed_by"
    ORDERS ||--o{ DISPATCH_OFFERS : "generates"
    USERS ||--o{ DISPATCH_OFFERS : "offered_to_rider"
    ORDERS |o--o{ PROCESSED_WEBHOOKS : "referenced_by"
    ORDERS ||--o{ OPS_DELAY_CLASSIFICATIONS : "classified_for"
    USERS ||--o{ OPS_DELAY_CLASSIFICATIONS : "reported_by"

    USERS {
        uuid id PK
        varchar email UK
        varchar name
        varchar password_hash
        enum role
        int capacity
        int active_orders_count
        float lat
        float lng
        timestamptz created_at
    }

    ORDERS {
        uuid id PK
        uuid customer_id FK
        uuid restaurant_id FK
        uuid rider_id FK
        enum status
        enum payment_status
        jsonb items
        numeric total
        float delivery_lat
        float delivery_lng
        varchar idempotency_key
        varchar idempotency_hash
        timestamptz placed_at
        timestamptz paid_at
        timestamptz accepted_at
        timestamptz ready_at
        timestamptz picked_up_at
        timestamptz delivered_at
        timestamptz cancelled_at
        text cancellation_reason
    }

    ORDER_STATUS_HISTORY {
        uuid id PK
        uuid order_id FK
        varchar from_status
        varchar to_status
        uuid changed_by FK
        text note
        timestamptz created_at
    }

    DISPATCH_OFFERS {
        uuid id PK
        uuid order_id FK
        uuid rider_id FK
        int attempt_round
        enum status
        timestamptz expires_at
        timestamptz created_at
        timestamptz responded_at
    }

    PROCESSED_WEBHOOKS {
        varchar event_id PK
        varchar event_type
        uuid order_id FK
        numeric amount
        int signature_timestamp
        timestamptz processed_at
    }

    OPS_DELAY_CLASSIFICATIONS {
        uuid id PK
        uuid order_id FK
        uuid reported_by FK
        text question
        varchar order_status
        enum reason
        enum severity
        text summary
        jsonb evidence
        timestamptz created_at
    }
```

### Tables, Enums & Constraints (`app/db/models.py`)

**Domain Enums**
- `user_role`: `customer`, `restaurant`, `rider`, `admin`
- `order_status`: `PLACED`, `ACCEPTED`, `READY`, `PICKED_UP`, `DELIVERED`, `CANCELLED`
- `payment_status`: `PENDING`, `PAID`, `FAILED`
- `offer_status`: `PENDING`, `ACCEPTED`, `EXPIRED`, `REJECTED`, `CANCELLED`
- `delay_reason`: `NONE`, `ORDER_NOT_FOUND`, `PAYMENT_PENDING`, `PAYMENT_FAILED`, `RESTAURANT_ACCEPT_DELAY`, `RESTAURANT_PREP_DELAY`, `NO_RIDER_AVAILABLE`, `RIDER_OFFLINE`, `RIDER_PICKUP_DELAY`, `RIDER_TRAFFIC_DELAY`
- `delay_severity`: `LOW`, `MEDIUM`, `HIGH`

**Integrity Constraints & Key Indexes**

| Table | Primary Key | Constraints / Indexes | Purpose |
| :--- | :--- | :--- | :--- |
| `users` | `id` (`UUID`) | Unique `email`; Check `capacity >= 1`, `active_orders_count >= 0`, `active_orders_count <= capacity`; indexed `role` | Single-table actor store with DB-enforced rider capacity guardrails. |
| `orders` | `id` (`UUID`) | Check `total >= 0`; Unique `(customer_id, idempotency_key)`; indexed `customer_id`, `restaurant_id`, `rider_id`, `status`, `idempotency_key` | Core order state, lifecycle timestamps, immutable `JSONB` item snapshot, and per-customer idempotency. |
| `order_status_history` | `id` (`UUID`) | FKs to `orders.id` and `users.id`; indexed `order_id` | Append-only audit trail of order status transitions (`from_status` -> `to_status`). |
| `dispatch_offers` | `id` (`UUID`) | Partial unique `order_id WHERE status = 'PENDING'`; partial unique `order_id WHERE status = 'ACCEPTED'`; partial composite `(rider_id, expires_at) WHERE status = 'PENDING'` | Guarantees at most one active pending offer and one accepted offer per order under concurrent writes. |
| `processed_webhooks` | `event_id` (`String(255)`) | Nullable FK to `orders.id` (indexed) | Replay protection ledger storing `event_type`, `amount`, and `signature_timestamp`. |
| `ops_delay_classifications` | `id` (`UUID`) | FKs to `orders.id` and `users.id`; indexed `order_id`, `reason`, `created_at` | Structured admin feed of AI-classified order delays with `JSONB` evidence. |

---

## 4. Key Architectural Decisions & Trade-offs

| Decision | Benefit | Trade-off |
| :--- | :--- | :--- |
| **PostgreSQL partial unique indexes + `SELECT ... FOR UPDATE`** | Double-dispatch and double-acceptance prevention is enforced atomically at the database layer rather than relying solely on application locks. | Slight write contention on hot `orders` / `users` rows during peak bursts; kept low by keeping transactions short and moving GPS writes to Redis. |
| **Single `users` table for all roles** | Simplifies JWT authentication, RBAC checks, and foreign keys across `orders`, `order_status_history`, and `ops_delay_classifications`. | Rider-specific columns (`capacity`, `active_orders_count`, `lat`, `lng`) exist on customer, restaurant, and admin rows as well. |
| **Order `items` stored as `JSONB`** | Preserves an exact point-in-time snapshot of items on a single row read for order lookup and SSE `snapshot` events. | Cross-order analytics on individual items require JSONB querying instead of simple joins on an `order_items` table. |
| **Nullable `UNIQUE (customer_id, idempotency_key)`** | Multiple orders without an `Idempotency-Key` header remain allowed (`NULL != NULL` in PostgreSQL), while duplicate keys per customer are rejected and checked with `idempotency_hash`. | Requires application-level hash comparison to return a clear conflict error when the same key is reused with a different payload. |
| **String columns for audit log statuses (`from_status`, `to_status`, `order_status`)** | Keeps `order_status_history` and `ops_delay_classifications` decoupled from PostgreSQL `ENUM` migrations if lifecycle states change. | Less strict DB-level enum validation on historical rows than `orders.status`. |
| **Redis `GEO` + 60s TTL + Pub/Sub for SSE** | Keeps 5-second rider location pings and live fan-out off PostgreSQL hot write paths. | Pub/Sub is fire-and-forget; reconnecting SSE clients rely on the initial `snapshot` event to resync state. |
| **Dedicated dispatch worker (`app/worker.py`) + Lua scheduler** | Decouples offer retries and 30-second timeouts from HTTP request threads so background timing survives API restarts. | Requires running a second worker process in production (`docker-compose.yml` separates it cleanly; on single-service free tiers like Render Free Web Service, only the API service runs unless a separate worker service is added). |
| **Database-backed webhook replay ledger (`processed_webhooks`)** | Survives restarts and horizontal scaling across multiple API instances, paired with `WEBHOOK_TOLERANCE_SECONDS` timestamp validation. | Adds one extra PK insert per webhook and requires periodic retention cleanup at high volume. |
| **Configurable LLM fallback (`LLM_PROVIDER=auto`)** | Supports `gemini-2.5-flash` and `gpt-4o-mini` with tool-grounded DB queries so delay answers reflect live state rather than hallucinations. | Latency and availability depend on external LLM API keys when enabled. |
| **Render Free Tier Hosting** | Zero-cost public deployment (Web Service + PostgreSQL + Key Value Redis in Singapore) for evaluation. | Free web instances spin down after ~15 minutes of inactivity (~50s cold-start on the next request), and Free PostgreSQL instances expire after 30 days. |
