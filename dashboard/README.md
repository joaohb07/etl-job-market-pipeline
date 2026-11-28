# Job Market Analytics Dashboard & DuckDB Query Engine

<p align="left">
  <a href="https://github.com/joaohb07/etl-job-market-pipeline" target="_blank">
    <img alt="GitHub Repository" src="https://badgen.net/badge/icon/Source%20Code?icon=github&label=GitHub&color=black" />
  </a>
  <img alt="Query Engine" src="https://badgen.net/badge/OLAP/Embedded%20DuckDB?color=FFF000" />
  <img alt="Backend" src="https://badgen.net/badge/Backend/Node.js%2022%20%2B%20Express?color=339933" />
  <img alt="Frontend" src="https://badgen.net/badge/Frontend/React%20%2B%20Vite%20%2B%20Tailwind?color=38BDF8" />
  <img alt="Tests" src="https://badgen.net/badge/Tests/node%3Atest%20Passing?color=green" />
</p>

> **An embedded OLAP analytics service and interactive React SPA** (`dashboard/`) that queries Hive-partitioned **Silver** and **Gold Parquet** datasets directly from the shared Data Lake volume using an in-memory **DuckDB** engine—requiring zero external database servers—while providing an **in-app pipeline notification center**, **dynamic ETL schedule controls**, and unified RabbitMQ/PySpark observability.

---

## Purpose & Role in the Ecosystem

Traditional data lake architectures often require spinning up heavy external warehousing infrastructure (such as PostgreSQL, ClickHouse, or Trino) just to serve analytical dashboards.

The `dashboard` service eliminates that operational overhead by embedding **DuckDB (`@duckdb/node-api`)** directly inside a lightweight Node.js/Express BFF (*Backend for Frontend*):

1. **Zero-ETL Warehouse Serving:** Queries `data/gold/` and `data/silver/jobs/` Parquet partitions in place via vectorized SQL with Hive partition pruning (`hive_partitioning = true`).
2. **Interactive Data Lake Exploration:** Exposes sub-second parameterized filtering (`search`, `source`, `skill` array containment via `list_contains()`, and `remoteOnly` predicates) across deduplicated Silver job records.
3. **In-App Pipeline Notification Center:** Proxies `/api/notifications` to the `notification-service` (`:4000`), rendering a dedicated UI tab with unread badges, execution status feeds (`SUCCESS`, `FAILED`, `DLQ`), and read/clear controls—without requiring external Discord/Slack webhooks or exposing extra ports.
4. **Dynamic ETL Schedule Management:** Persists user-configured execution intervals (`1h`, `3h`, `6h`, `12h`, `24h`) or pause states to `metrics/schedule_config.json`, which the ETL container polls dynamically at runtime.

---

## System Architecture & Request Flow

```mermaid
flowchart TD
    Browser["🌐 Browser Client<br/>(React + Tailwind SPA)"] -->|"HTTP /api/* & Static Assets"| Express["⚡ Express BFF Server (:3000)<br/>(server/src/index.js)"]

    subgraph Lake ["Shared Docker Volumes"]
        Gold[("🥇 Gold Parquet (:ro)<br/>top_skills & source_summary")]
        Silver[("🥈 Silver Parquet (:ro)<br/>jobs/run_timestamp=*/source=*")]
        Metrics["📊 ETL Telemetry (:ro)<br/>metrics/last_run.json"]
        SchedCfg["⏱️ Schedule Config (:rw)<br/>metrics/schedule_config.json"]
    end

    subgraph Runtime ["Dashboard Container"]
        Express -->|"Parameterized SQL"| DuckDB["🦆 Embedded DuckDB (:memory:)<br/>(server/src/parquetReader.js)"]
        Express -->|"SPA Fallback"| Dist["📦 Compiled Vite Bundle<br/>(client/dist)"]
    end

    DuckDB -->|"read_parquet(..., hive_partitioning=true)"| Gold & Silver
    Express -->|"fs.readFileSync"| Metrics
    Express <-->|"GET / PUT /api/schedule"| SchedCfg
    Express <-.->|"GET /health, /events/history & /notifications<br/>(2s AbortController Timeout)"| Notifier["🐇 Notification Service (:4000)"]
```

---

## Key Engineering Decisions

1. **In-Memory DuckDB Singleton with Per-Request Connections (`parquetReader.js`):**
   Initializes a single `:memory:` `DuckDBInstance` lazily at startup and opens isolated `DuckDBConnection` handles per HTTP request (closed safely in `finally` blocks). This delivers zero-copy columnar Parquet scans without external database containers or connection contention.
2. **SQL Predicate Pushdown & Safe Parameter Binding:**
   User filters in `GET /api/jobs` (`search`, `source`, `skill`, `remote=true`) are compiled dynamically into positional prepared-statement parameters (`$1`, `$2`, ...) and pushed down into DuckDB's Parquet scanner, leveraging native `list_contains(skills, $n)` array filtering and clamped pagination (`limit <= 100`).
3. **DuckDB Native Type Normalization (`normalizeDuckValue`):**
   Recursively converts DuckDB Node API wrapper structures—such as `BigInt` counts, `DuckDBListValue` skill arrays (`.items`), and `DuckDBDateValue` epoch day offsets (`.days`)—into clean, JSON-serializable JavaScript primitives.
4. **Same-Origin BFF Proxy for Notifications & Schedule Control:**
   Instead of requiring the browser to reach `notification-service:4000` directly, Express proxies `/api/notifications` (`GET`, `PATCH /read-all`, `DELETE`) behind a `2000ms` `AbortController` timeout and atomically persists schedule changes (`PUT /api/schedule`) to `metrics/schedule_config.json`.
5. **Single-Origin Production Serving & Relative API Paths:**
   In production, Express serves the pre-built Vite bundle (`client/dist`) alongside `/api/*` routes, while the React client (`App.jsx`) issues relative `fetch('api/...')` calls so the application works seamlessly behind reverse-proxy subpaths.

---

## Service Directory Structure

```text
dashboard/
├── server/
│   ├── src/
│   │   ├── index.js          # Express REST API (/api/analytics/overview, /api/jobs, /api/notifications, /api/schedule, /api/observability)
│   │   └── parquetReader.js  # Embedded DuckDB singleton, Hive partition resolver & parameterized Parquet queries
│   ├── tests/
│   │   └── analytics.test.js # Integration tests against Silver/Gold Parquet datasets & schedule API using node:test
│   └── package.json          # Backend dependencies (express, @duckdb/node-api)
├── client/
│   ├── src/
│   │   ├── App.jsx           # React SPA (Analytics view, In-App Notification Center tab, Schedule Config & Silver Explorer)
│   │   ├── main.jsx          # React 19 StrictMode entrypoint
│   │   └── index.css         # Tailwind CSS stylesheet
│   ├── index.html            # SPA HTML shell
│   ├── vite.config.js        # Vite bundler & dev-server proxy configuration
│   └── package.json          # Frontend dependencies (react, lucide-react, tailwindcss, vite)
├── Dockerfile                # Multi-stage build (Stage 1: Vite frontend build ➔ Stage 2: Node 22 runtime)
└── README.md                 # Dashboard architecture, API reference & testing documentation
```

---

## HTTP API Reference

### `GET /api/analytics/overview` — Gold Layer KPIs & Aggregations

Resolves the latest `run_timestamp` Hive partition across `data/gold/source_summary` and `data/gold/top_skills` and returns headline metrics.

**Response (`200 OK`):**

```json
{
  "available": true,
  "latestRunTimestamp": "2026-11-28T16-35-28Z",
  "kpis": {
    "totalJobs": 886,
    "remoteJobs": 412,
    "remoteSharePct": 46.5,
    "avgSalaryMinEur": 74500.0,
    "avgSalaryMaxEur": 108200.0
  },
  "sources": [
    {
      "source": "arbeitnow",
      "totalJobs": 870,
      "remoteJobs": 396,
      "remoteSharePct": 45.5,
      "avgSalaryMinEur": null,
      "avgSalaryMaxEur": null
    }
  ],
  "topSkills": [
    { "skill": "python", "jobCount": 142 },
    { "skill": "typescript", "jobCount": 98 }
  ]
}
```

### `GET /api/jobs` — Silver Layer Job Explorer

Queries and paginates curated job postings from `data/silver/jobs` for the active snapshot.

| Query Parameter | Type | Default | Description |
| :--- | :--- | :--- | :--- |
| `search` | `string` | `""` | Case-insensitive substring matched against `title`, `company`, or `location`. |
| `source` | `string` | `""` | Filters by ingestion source (`remotive` or `arbeitnow`). |
| `skill` | `string` | `""` | Matches jobs containing the normalized skill tag via DuckDB `list_contains()`. |
| `remote` | `boolean` | `false` | When `"true"`, returns only remote positions (`is_remote = true`). |
| `limit` | `number` | `20` | Number of rows returned per page (clamped between `1` and `100`). |
| `offset` | `number` | `0` | Zero-based pagination offset. |

### Pipeline Schedule & Notification Endpoints

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| **`GET`** | `/api/schedule` | Reads the active pipeline schedule (`mode`: `"scheduled"` or `"paused"`, `intervalSeconds`) from `schedule_config.json`. |
| **`PUT`** | `/api/schedule` | Validates (`3600`, `10800`, `21600`, `43200`, `86400`) and atomically persists updated schedule settings to `schedule_config.json`. |
| **`GET`** | `/api/notifications` | Proxies `{ unreadCount, notifications }` from `notification-service` for the in-app Notification Center tab. |
| **`PATCH`** | `/api/notifications/read-all` | Marks all pipeline notifications as read and resets the unread badge counter. |
| **`DELETE`** | `/api/notifications` | Clears all stored pipeline notifications. |
| **`GET`** | `/api/observability` | Returns `{ etl, eventBus, schedule }`, combining `metrics/last_run.json`, RabbitMQ worker health/counters, and current schedule settings. |
| **`GET`** | `/api/health` | Liveness probe returning `200 OK` (`status: "healthy"`). |

---

## Configuration (Environment Variables)

| Variable | Default | Description |
| :--- | :--- | :--- |
| `PORT` | `3000` | HTTP port bound by the Express server. |
| `DATA_DIR` | `/app/data` | Path to the mounted Data Lake volume containing `silver/` and `gold/` Parquet directories. |
| `METRICS_PATH` | `/app/metrics/last_run.json` | Filesystem path to the ETL telemetry JSON file. |
| `SCHEDULE_CONFIG_PATH` | `/app/metrics/schedule_config.json` | Shared JSON path where dynamic ETL schedule preferences are persisted. |
| `NOTIFIER_URL` | `http://notification-service:4000` | Internal base URL used to proxy notifications and poll RabbitMQ worker health. |

---

## Automated Testing & Local Development

### Running Backend Integration Tests (`node:test`)

The API test suite (`dashboard/server/tests/analytics.test.js`) uses Node's built-in **`node:test`** runner to validate DuckDB Parquet reads against `data/gold/` and `data/silver/jobs/`, `metrics/last_run.json` ingestion, and `GET`/`PUT /api/schedule`:

```bash
# Ensure at least one ETL run has populated data/ and metrics/
cd dashboard/server
npm install
npm test
```

### Running Frontend & Backend Locally in Development

```bash
# Terminal 1: Start Express + DuckDB API on port 3000
cd dashboard/server
DATA_DIR=../../data METRICS_PATH=../../metrics/last_run.json npm start

# Terminal 2: Start Vite dev server (proxies /api/* to localhost:3000)
cd dashboard/client
npm install
npm run dev
```