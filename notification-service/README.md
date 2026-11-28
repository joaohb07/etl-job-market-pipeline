# Event-Driven In-App Notification Service

<p align="left">
  <a href="https://github.com/joaohb07/etl-job-market-pipeline" target="_blank">
    <img alt="GitHub Repository" src="https://badgen.net/badge/icon/Source%20Code?icon=github&label=GitHub&color=black" />
  </a>
  <img alt="Runtime" src="https://badgen.net/badge/Node.js/22%20Alpine%20(ESM)?color=339933" />
  <img alt="Broker" src="https://badgen.net/badge/Message%20Broker/RabbitMQ%20AMQP?color=FF6600" />
  <img alt="Resilience" src="https://badgen.net/badge/Pattern/Exponential%20Retry%20%2B%20DLQ?color=blue" />
  <img alt="Tests" src="https://badgen.net/badge/node%3Atest/Passing?color=green" />
</p>

> **An asynchronous, event-driven Node.js microservice** (`notification-service/`) that decouples ETL execution observability from user-facing alert delivery. It ingests domain events via an HTTP producer API, routes them through **RabbitMQ** topic exchanges, enforces **exponential-backoff retries** via TTL-backed queues, isolates poisoned or undeliverable messages in a **Dead Letter Queue (DLQ)**, and persists structured notifications (`metrics/notifications.json`) for the Dashboard's in-app Notification Center.

---

## Purpose & Role in the Ecosystem

In data engineering pipelines, coupling outbound alert delivery directly to batch processing jobs introduces tight runtime dependencies—transient failures or downstream unavailability can stall or fail the data pipeline itself, while requiring external third-party webhook credentials creates unnecessary setup friction.

The `notification-service` solves this by acting as a **self-contained asynchronous message boundary and in-app notification store**:
1. **Non-Blocking Event Ingestion:** The Python ETL orchestrator (`etl/src/observability/notifier.py`) fires a fast `POST /events` request and immediately completes its lifecycle.
2. **Guaranteed Durability:** Events are persisted to RabbitMQ (`persistent: true`, durable exchanges and queues) so notifications survive service restarts.
3. **Structured In-App Notification Feed:** Consumed events are transformed into rich UI notifications (`success`, `error`, or DLQ `warning`), persisted atomically to `/app/metrics/notifications.json`, and served to the React Dashboard with unread badge tracking (`GET /notifications`, `PATCH /notifications/read-all`).
4. **Fault Isolation & Recovery:** Transient delivery errors are automatically retried with exponential backoff (`2s → 4s → 8s`) without blocking new incoming messages, while permanently failing payloads are quarantined in a Dead Letter Queue and surfaced as warning alerts.

---

## System Architecture & Message Topology

```mermaid
flowchart TD
    ETL["🐍 Python ETL Pipeline<br/>(notifier.py)"] -->|"POST /events<br/>(202 Accepted)"| API["⚡ Express HTTP Producer<br/>(index.js)"]
    API -->|"Publish (Topic)<br/>etl.# / job.#"| Exchange[["🐇 job_market.events<br/>(Topic Exchange)"]]

    Exchange --> MainQ[("📥 job_market.notifications.q<br/>(Main Work Queue)")]
    MainQ -->|"prefetch(1)"| Worker["⚙️ AMQP Consumer Worker<br/>(consumer.js)"]

    Worker -->|"Build Structured Alert"| Dispatcher["📤 Notification Dispatcher<br/>(dispatcher.js)"]
    Dispatcher -->|"Atomic Write"| Store[("💾 metrics/notifications.json<br/>(Persistent In-App Feed)")]
    Dispatcher -.->|"Optional if WEBHOOK_URL set"| Webhook["🔔 Discord / Slack Webhook"]

    Store -->|"GET /notifications<br/>PATCH /notifications/read-all"| DashBFF["🖥️ Dashboard BFF & UI<br/>(:3000)"]

    Worker -->|"Attempt <= MAX_RETRIES<br/>(Per-Message TTL)"| RetryQ[("⏳ job_market.notifications.retry.q<br/>(Exponential Backoff Queue)")]
    RetryQ -.->|"TTL Expired<br/>(x-dead-letter-exchange)"| Exchange

    Worker -->|"Retries Exhausted /<br/>Malformed JSON"| DLX[["☠️ job_market.events.dlx<br/>(Fanout DLX)"]]
    DLX --> DLQ[("🗄️ job_market.notifications.dlq<br/>(Dead Letter Queue)")]
```

---

## RabbitMQ Topology Breakdown

| Broker Component | Type & Durability | Role & Routing Behavior |
| :--- | :--- | :--- |
| **`job_market.events`** | `topic` Exchange (Durable) | Primary ingress exchange receiving events keyed by domain topic (e.g., `etl.pipeline.completed`, `etl.pipeline.failed`). |
| **`job_market.notifications.q`** | Classic Queue (Durable) | Bound to `etl.#` and `job.#`. Consumed by the worker with `prefetch(1)` and manual acknowledgments (`noAck: false`). |
| **`job_market.notifications.retry.q`** | Classic Queue (Durable + DLX) | Holds failed messages with a per-message `expiration` (`RETRY_BASE_DELAY_MS * 2^attempt`). Upon TTL expiration, RabbitMQ automatically re-routes the message back to `job_market.events`. |
| **`job_market.events.dlx`** | `fanout` Exchange (Durable) | Dead Letter Exchange triggered when a message exceeds `MAX_RETRIES` or contains unparseable JSON. |
| **`job_market.notifications.dlq`** | Classic Queue (Durable) | Quarantines dead-lettered messages with diagnostic headers (`x-retry-count`, `x-last-error`, `x-dead-lettered-at`). |

---

## Key Engineering & Resilience Decisions

1. **Zero-Dependency In-App Notification Store (`consumer.js` & `dispatcher.js`):**
   Transforms raw ETL domain events into structured UI notification cards (`id`, `severity`, `title`, `summary`, `metrics`, `read`, `createdAt`) and persists the latest 50 entries atomically (`tmp` + `rename`) to `metrics/notifications.json`. Optional external webhook delivery (`WEBHOOK_URL`) remains supported if configured, without being required.
2. **TTL-Based Exponential Backoff Without Consumer Blocking:**
   Instead of calling `setTimeout` inside the Node.js event loop (which blocks `prefetch(1)` throughput and loses state on container restart), failed messages are republished to `job_market.notifications.retry.q` with an explicit AMQP `expiration` header (`2000ms`, `4000ms`, `8000ms`). RabbitMQ natively holds the message and dead-letters it back into the main exchange when the timer expires.
3. **Poison-Message Quarantine (`DLQ`):**
   If a message arrives with invalid UTF-8/JSON syntax or exhausts `MAX_RETRIES`, the consumer routes it directly to `job_market.events.dlx` with enriched error metadata headers, records a `warning` notification in the feed, and acknowledges (`ack`) the original delivery so the main queue never enters an infinite poison-message loop.
4. **Graceful Startup & Reconnection Loop (`broker.js`):**
   Because container orchestrators start Node.js faster than the Erlang/RabbitMQ VM initializes, `connectBrokerWithRetry` retries AMQP handshakes (`10` attempts × `3000ms`) before asserting topology and starting the consumer.
5. **Hardened Container Runtime (`Dockerfile`):**
   Packaged on `node:22-alpine` installing production dependencies only (`npm install --omit=dev`) and executing under the unprivileged `node` user (`USER node`).

---

## Service Directory Structure

```text
notification-service/
├── src/
│   ├── broker.js            # RabbitMQ connection retry loop & durable exchange/queue topology setup
│   ├── consumer.js          # AMQP consumer worker, exponential backoff scheduler, DLQ router & JSON persistence
│   ├── dispatcher.js        # Structured in-app notification builder & optional webhook dispatcher
│   └── index.js             # Express HTTP producer API (/events), notification feed & observability endpoints
├── tests/
│   └── notification.test.js # Integration & unit tests using Node's native test runner (node:test)
├── Dockerfile               # Hardened Node 22 Alpine runtime image (non-root USER node)
├── package.json             # ES Module configuration, Express & amqplib dependencies
└── README.md                # Notification microservice architecture & API documentation
```

---

## HTTP API Reference

### `POST /events` — Publish Domain Event
Validates an incoming event payload and publishes a persistent message to `job_market.events`.

**Request Body:**
```json
{
  "type": "etl.pipeline.completed",
  "source": "job-market-etl",
  "payload": {
    "run_timestamp": "2026-11-28T12-00-00Z",
    "silver": { "rows_valid": 886, "rows_dropped": 30 },
    "sources": {
      "remotive": { "rows_extracted": 16 },
      "arbeitnow": { "rows_extracted": 900 }
    },
    "total_pipeline_duration_ms": 26967.1
  }
}
```

**Response (`202 Accepted`):**
```json
{
  "accepted": true,
  "eventId": "f47ac10b-58cc-4372-a567-0e02b2c3d479",
  "routingKey": "etl.pipeline.completed"
}
```

### In-App Notification Feed Endpoints

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| **`GET`** | `/notifications` | Returns `{ unreadCount, notifications }` with the persisted chronological feed of pipeline alerts. |
| **`PATCH`** | `/notifications/read-all` | Marks all stored notifications as `read: true` and returns `{ unreadCount: 0 }`. |
| **`PATCH`** | `/notifications/:id/read` | Marks a single notification by `eventId` as read. |
| **`DELETE`** | `/notifications` | Clears all stored notifications from memory and `notifications.json`. |

### Observability & Operations Endpoints

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| **`GET`** | `/health` | Returns `200 OK` (`healthy`) when connected to RabbitMQ or `503 Service Unavailable` (`degraded`) if the broker channel is down, alongside `unreadCount` and aggregate counters. |
| **`GET`** | `/events/history` | Exposes live service metrics (`published`, `processed`, `retried`, `deadLettered`) and recent delivery audit records. |
| **`GET`** | `/dlq` | Queries RabbitMQ directly via `channel.checkQueue()` to inspect current message depth and consumer count on `job_market.notifications.dlq`. |

---

## Configuration (Environment Variables)

| Variable | Default | Description |
| :--- | :--- | :--- |
| `PORT` | `4000` | HTTP port bound by the Express server. |
| `RABBITMQ_URL` | `amqp://guest:guest@rabbitmq:5672` | AMQP connection URI for the RabbitMQ broker. |
| `NOTIFICATIONS_PATH` | `/app/metrics/notifications.json` | Filesystem path on the shared volume where in-app notifications are persisted. |
| `NOTIFY_ON_SUCCESS` | `true` | Set to `false` to suppress `etl.pipeline.completed` alerts while still delivering `etl.pipeline.failed` alerts. |
| `MAX_RETRIES` | `3` | Maximum retry attempts before routing a failed message to the Dead Letter Queue. |
| `RETRY_BASE_DELAY_MS` | `2000` | Base delay in milliseconds for exponential backoff (`base * 2^attempt`). |
| `WEBHOOK_URL` | `""` *(optional)* | Optional Discord or Slack incoming webhook URL if external forwarding is desired alongside the in-app feed. |

---

## Automated Testing

The test suite (`notification-service/tests/notification.test.js`) uses Node.js's built-in **`node:test`** and **`node:assert/strict`** modules with an in-memory mock AMQP channel and native `fetch`—requiring zero external test frameworks or running RabbitMQ instances:

```bash
cd notification-service
npm install
npm test
```

### Test Coverage Breakdown
- **In-App Notification Formatting & Persistence:** Verifies structured notification generation for `completed` and `failed` runs, plus `GET`, `PATCH /read-all`, and `DELETE` operations on `/notifications`.
- **Producer Validation & Publishing:** Verifies `400 Bad Request` rejection on missing `type` fields, `202 Accepted` responses, persistent message flags, and `serviceStats.published` counter increments.
- **Dead Letter Queue Escalation:** Verifies that messages reaching `MAX_RETRIES` are published to `job_market.events.dlx`, tracked under `serviceStats.deadLettered`, and surfaced as `warning` notifications in the feed.