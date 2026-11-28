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

> **An embedded OLAP analytics service and interactive React SPA** (`dashboard/`) that queries Hive-partitioned **Silver** and **Gold Parquet** datasets directly from the shared Data Lake volume using an in-memory **DuckDB** engine—requiring zero external database servers—while unifying ETL execution telemetry and RabbitMQ worker health into a single observability interface.

---

## Purpose & Role in the Ecosystem

Traditional data lake architectures often require spinning up heavy external warehousing infrastructure (such as PostgreSQL, ClickHouse, or Trino) just to serve analytical dashboards.

The `dashboard` service eliminates that operational overhead by embedding **DuckDB (`@duckdb/node-api`)** directly inside a lightweight Node.js/Express API:

1. **Zero-ETL Warehouse Serving:** Queries `data/gold/` and `data/silver/jobs/` Parquet partitions in place via vectorized SQL with Hive partition pruning (`hive_partitioning = true`).
2. **Interactive Data Lake Exploration:** Exposes sub-second parameterized filtering (`search`, `source`, `skill` array containment via `list_contains()`, and `remoteOnly` predicates) across deduplicated Silver job records.
3. **Unified Pipeline & Event Bus Observability:** Combines batch telemetry from `metrics/last_run.json` with live HTTP health/history polling from the `notification-service` (`EVENT_BUS`), surfacing end-to-end operational health alongside business KPIs.

---

## System Architecture & Request Flow

```mermaid
flowchart TD
    Browser["🌐 Browser Client<br/>(React + Tailwind SPA)"] -->|"HTTP /api/* & Static Assets"| Express["⚡ Express Server (:3000)<br/>(server/src/index.js)"]

    subgraph Lake ["Shared Docker Volumes (:ro)"]
        Gold[("🥇 Gold Parquet<br/>top_skills & source_summary")]
        Silver[("🥈 Silver Parquet<br/>jobs/run_timestamp=*/source=*")]
        Metrics["📊 ETL Telemetry<br/>metrics/last_run.json"]
    end

    subgraph Runtime ["Dashboard Container"]
        Express -->|"Parameterized SQL"| DuckDB["🦆 Embedded DuckDB (:memory:)<br/>(server/src/parquetReader.js)"]
        Express -->|"SPA Fallback"| Dist["📦 Compiled Vite Bundle<br/>(client/dist)"]
    end

    DuckDB -->|"read_parquet(..., hive_partitioning=true)"| Gold & Silver
    Express -->|"fs.readFileSync"| Metrics
    Express -.->|"GET /health & /events/history<br/>(2s AbortController Timeout)"| Notifier["🐇 Notification Service (:4000)"]
```

---

## Key Engineering Decisions

1. **In-Memory DuckDB Singleton with Per-Request Connections (`parquetReader.js`):**
   Initializes a single `:memory:` `DuckDBInstance` lazily at startup and opens isolated `DuckDBConnection` handles per HTTP request (closed safely in `finally` blocks). This delivers zero-copy columnar Parquet scans without external database containers or connection contention.
2. **SQL Predicate Pushdown & Safe Parameter Binding:**
   User filters in `GET /api/jobs` (`search`, `source`, `skill`, `remote=true`) are compiled dynamically into positional prepared-statement parameters (`$1`, `$2`, ...) and pushed down into DuckDB's Parquet scanner, leveraging native `list_contains(skills, $n)` array filtering and clamped pagination (`limit <= 100`).
3. **DuckDB Native Type Normalization (`normalizeDuckValue`):**
   Recursively converts DuckDB Node API wrapper structures—such as `BigInt` counts, `DuckDBListValue` skill arrays (`.items`), and `DuckDBDateValue` epoch day offsets (`.days`)—into clean, JSON-serializable JavaScript primitives.
4. **Fault-Tolerant Observability Polling (`AbortController`):**
   `GET /api/observability` polls `notification-service` (`/health` and `/events/history`) in parallel behind a strict `2000ms` `AbortController` timeout. If RabbitMQ or the notification worker is offline, the dashboard gracefully degrades (`eventBus.available = false`) without blocking analytics queries.
5. **Single-Origin Production Serving & Relative API Paths:**
   In production, Express serves the pre-built Vite bundle (`client/dist`) alongside `/api/*` routes, while the React client (`App.jsx`) issues relative `fetch('api/...')` calls so the application works seamlessly behind reverse-proxy subpaths.

---

## Service Directory Structure

```text
dashboard/
├── server/
│   ├── src/
│   │   ├── index.js          # Express REST API (/api/analytics/overview, /api/jobs, /api/observability) & SPA host
│   │   └── parquetReader.js  # Embedded DuckDB singleton, Hive partition resolver & parameterized Parquet queries
│   ├── test/
│   │   └── analytics.test.js # Integration tests against Silver/Gold Parquet datasets using node:test
│   └── package.json          # Backend dependencies (express, @duckdb/node-api)
├── client/
│   ├── src/
│   │   ├── App.jsx           # React dashboard UI (KPI cards, interactive skill bars, telemetry & Silver table)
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

### `GET /api/observability` & `GET /api/health`

* **`GET /api/observability`:** Returns `{ etl, eventBus }`, combining the parsed `metrics/last_run.json` summary with live RabbitMQ connection and delivery stats (`processed`, `retried`, `deadLettered`) from `notification-service`.
* **`GET /api/health`:** Liveness probe returning `200 OK` (`status: "healthy"`).

---

## Configuration (Environment Variables)

| Variable | Default | Description |
| :--- | :--- | :--- |
| `PORT` | `3000` | HTTP port bound by the Express server. |
| `DATA_DIR` | `/app/data` | Path to the mounted Data Lake volume containing `silver/` and `gold/` Parquet directories. |
| `METRICS_PATH` | `/app/metrics/last_run.json` | Filesystem path to the ETL telemetry JSON file. |
| `NOTIFIER_URL` | `http://notification-service:4000` | Internal base URL used to poll RabbitMQ worker health and event history. |

---

## Automated Testing & Local Development

### Running Backend Integration Tests (`node:test`)

The API test suite (`dashboard/server/test/analytics.test.js`) uses Node's built-in **`node:test`** runner to validate DuckDB Parquet reads against `data/gold/` and `data/silver/jobs/` as well as `metrics/last_run.json` ingestion:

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