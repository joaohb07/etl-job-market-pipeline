# Job Market Data Lakehouse & Event-Driven Analytics Platform

<p align="left">
  <a href="https://github.com/joaohb07/etl-job-market-pipeline" target="_blank">
    <img alt="GitHub Repository" src="https://badgen.net/badge/icon/Source%20Code?icon=github&label=GitHub&color=black" />
  </a>
  <img alt="Engine" src="https://badgen.net/badge/ETL/Python%20%2B%20PySpark%203.5?color=E25A1C" />
  <img alt="Architecture" src="https://badgen.net/badge/Data%20Lake/Medallion%20Parquet?color=blue" />
  <img alt="Messaging" src="https://badgen.net/badge/Event%20Bus/RabbitMQ%20%2B%20DLQ?color=FF6600" />
  <img alt="OLAP" src="https://badgen.net/badge/Analytics/Embedded%20DuckDB?color=FFF000" />
  <img alt="Frontend" src="https://badgen.net/badge/UI/React%20%2B%20Tailwind?color=38BDF8" />
  <img alt="Container" src="https://badgen.net/badge/Orchestration/Docker%20Compose?color=2496ED" />
</p>

> **An end-to-end, containerized Data Engineering & Full Stack Analytics platform** that ingests live remote/EU job market listings and ECB foreign-exchange rates, processes them through a **Medallion Architecture (`Bronze → Silver → Gold`)** using **PySpark**, dispatches asynchronous execution alerts over **RabbitMQ** (with TTL exponential backoff and Dead Letter Queue isolation), and serves interactive analytics directly from **Parquet** partitions via an embedded **DuckDB** query engine and **React** dashboard.

---

## End-to-End System Architecture

```mermaid
flowchart TD
    subgraph External ["External Public REST APIs"]
        Remotive["🌐 Remotive API"]
        Arbeitnow["🌐 Arbeitnow API"]
        Frankfurter["💱 Frankfurter ECB FX API"]
    end

    subgraph ETL ["1. Batch Ingestion & PySpark Engine (etl/)"]
        Extractor["📥 Python Extractor<br/>(Retry/Backoff + Pruning)"]
        Bronze[("🥉 Bronze Layer<br/>data/bronze/*.jsonl")]
        Spark["⚡ PySpark Transformer<br/>(Explicit Schemas + FX Broadcast Join)"]
        DQ{"🛡️ Data Quality Gate"}
        Silver[("🥈 Silver Layer<br/>data/silver/jobs/*.parquet")]
        Gold[("🥇 Gold Layer<br/>top_skills & source_summary")]
        Metrics["📊 metrics/last_run.json"]
    end

    subgraph EventBus ["2. Asynchronous Event Bus (notification-service/)"]
        NotifierAPI["⚡ Express Producer (:4000)"]
        RMQ[["🐇 RabbitMQ Topic Exchange<br/>(Retry TTL + Fanout DLX/DLQ)"]]
        Worker["⚙️ AMQP Consumer Worker"]
        Webhook["🔔 Discord / Slack Webhook<br/>(or Audit Ring Buffer)"]
    end

    subgraph Serving ["3. Embedded OLAP & UI (dashboard/)"]
        DuckDB["🦆 Embedded DuckDB (:memory:)"]
        DashAPI["⚡ Express API & SPA Host (:3000)"]
        Browser["🖥️ React + Tailwind Dashboard"]
    end

    Remotive & Arbeitnow & Frankfurter --> Extractor
    Extractor --> Bronze --> Spark --> DQ
    DQ --> Silver --> Gold
    Extractor & DQ -.-> Metrics
    Metrics -.->|"POST /events"| NotifierAPI
    NotifierAPI --> RMQ --> Worker --> Webhook

    Gold & Silver -->|"read_parquet(..., hive_partitioning=true)"| DuckDB
    Metrics --> DashAPI
    NotifierAPI -.->|"GET /health & /events/history"| DashAPI
    DuckDB --> DashAPI <--> Browser
```

---

## Core Services & Dedicated Documentation

This repository is organized as a multi-service Docker Compose stack. Each core subsystem includes its own deep-dive architectural README:

| Service | Directory | Tech Stack | Role & Dedicated Documentation |
| :--- | :--- | :--- | :--- |
| **ETL & Medallion Pipeline** | [`etl/`](./etl/README.md) | Python 3.11, PySpark 3.5, OpenJDK 17, Pytest | Extracts raw APIs to JSONL (`Bronze`), enforces `StructType` schemas, normalizes EUR salaries via broadcast FX joins, validates data quality gates, and writes Hive-partitioned `Silver` & `Gold` Parquet datasets. ➔ **[Read ETL README](./etl/README.md)** |
| **Notification Microservice** | [`notification-service/`](./notification-service/README.md) | Node.js 22, Express, RabbitMQ (`amqplib`), `node:test` | Decouples ETL observability from external webhook latency using durable topic exchanges, TTL-backed exponential backoff queues, and a Dead Letter Queue (DLQ). ➔ **[Read Notification Service README](./notification-service/README.md)** |
| **Analytics Dashboard & OLAP API** | [`dashboard/`](./dashboard/README.md) | Node.js 22, Express, `@duckdb/node-api`, React 19, Vite, Tailwind | Queries `Silver` and `Gold` Parquet partitions in place via embedded DuckDB SQL with predicate pushdown, while aggregating ETL and RabbitMQ observability telemetry. ➔ **[Read Dashboard README](./dashboard/README.md)** |
| **Message Broker** | `rabbitmq` (Docker Image) | `rabbitmq:3.13-management-alpine` | Durable AMQP 0-9-1 broker backing event routing, retry TTL expiration, and DLQ quarantine (management UI exposed on `:15672`). |

---

## Repository Structure

```text
etl-job-market-pipeline/
├── etl/                        # Python + PySpark Medallion ETL pipeline & Pytest suite
│   ├── src/                    # extract/, schemas/, transform/ (Spark + DQ gates), observability/
│   ├── tests/                  # Unit & Spark transformation tests
│   ├── pipeline.py             # End-to-end orchestrator
│   ├── entrypoint.sh           # 'once' and 'scheduled' container execution modes
│   ├── Dockerfile
│   └── README.md               # 📘 Detailed ETL architecture & testing docs
├── notification-service/       # Event-driven RabbitMQ producer/consumer microservice
│   ├── src/                    # broker.js, consumer.js, dispatcher.js, index.js
│   ├── test/                   # Native node:test unit & integration tests
│   ├── Dockerfile
│   └── README.md               # 📘 Detailed AMQP topology & resilience docs
├── dashboard/                  # Embedded DuckDB OLAP API + React/Tailwind SPA
│   ├── server/                 # Express REST API, DuckDB Parquet reader & node:test suite
│   ├── client/                 # React + Vite + Tailwind analytical interface
│   ├── Dockerfile              # Multi-stage frontend + backend production build
│   └── README.md               # 📘 Detailed DuckDB query & API docs
├── data/                       # Shared Data Lake volume (bronze/, silver/, gold/) [gitignored]
├── metrics/                    # Shared ETL execution telemetry (last_run.json) [gitignored]
├── docker-compose.yml          # Full multi-container stack orchestration
├── .env.example                # Environment variable template
└── README.md                   # You are here
```

---

## Quick Start (Docker Compose)

Running the entire platform requires only **Docker** and **Docker Compose**—no local Java, Spark, Python, or Node.js installations are needed.

### 1. Clone & Configure Environment

```bash
git clone https://github.com/joaohb07/etl-job-market-pipeline.git
cd etl-job-market-pipeline

cp .env.example .env
```

*(Optional)* Edit `.env` to configure `WEBHOOK_URL` (Discord or Slack incoming webhook), `RUN_MODE` (`once` or `scheduled`), or `SCHEDULE_INTERVAL_SECONDS`. If `WEBHOOK_URL` is left blank, `notification-service` automatically runs in **audit-log mode**, recording all processed events in memory and stdout.

### 2. Build & Launch the Stack

```bash
docker compose up -d --build
```

This single command orchestrates:
1. **`rabbitmq`:** Starts the AMQP broker and waits until `rabbitmq-diagnostics ping` passes its healthcheck.
2. **`notification-service`:** Connects to RabbitMQ, asserts durable exchanges/queues (`job_market.events`, retry queue, DLQ), and binds port `4000`.
3. **`etl`:** Runs an initial extraction and PySpark transformation pass, materializing `data/silver/jobs/` and `data/gold/` Parquet partitions, writing `metrics/last_run.json`, and publishing `etl.pipeline.completed` to the event bus.
4. **`dashboard`:** Mounts `./data` and `./metrics` read-only (`:ro`), initializes embedded DuckDB, and serves the web UI and REST API on port `3000`.

### 3. Access the Interfaces

| Interface | URL | Description |
| :--- | :--- | :--- |
| **Analytics Dashboard** | `http://localhost:3000` | Gold KPIs, top skills chart, Silver job explorer & live pipeline/event-bus health. |
| **Notification API Health** | `http://localhost:4000/health` | Real-time RabbitMQ worker status and event delivery counters. |
| **RabbitMQ Management** | `http://localhost:15672` | Broker UI (`guest` / `guest`) to inspect queues, message rates, and DLQ depth. |

### 4. Re-Trigger an On-Demand ETL Run

```bash
docker compose run --rm -e RUN_MODE=once etl
```

---

## Configuration Reference (`.env`)

| Variable | Default | Description |
| :--- | :--- | :--- |
| `RUN_MODE` | `once` | ETL execution mode: `once` (run and exit) or `scheduled` (continuous loop). |
| `SCHEDULE_INTERVAL_SECONDS` | `3600` | Sleep interval between runs when `RUN_MODE=scheduled`. |
| `SPARK_DRIVER_MEMORY` | `1g` | JVM heap allocation for the local PySpark driver. |
| `WEBHOOK_URL` | `""` *(empty)* | Discord or Slack webhook URL for pipeline alerts (`audit-log` fallback if empty). |
| `NOTIFY_ON_SUCCESS` | `true` | Emit alerts on `etl.pipeline.completed` in addition to `etl.pipeline.failed`. |
| `MAX_RETRIES` | `3` | Retry attempts before routing failed events to `job_market.notifications.dlq`. |
| `RETRY_BASE_DELAY_MS` | `2000` | Base delay for TTL exponential backoff (`2s → 4s → 8s`). |
| `DASHBOARD_PORT` | `3000` | Host port mapped to the Analytics Dashboard container. |
| `NOTIFIER_PORT` | `4000` | Host port mapped to the Notification Microservice container. |

---

## Running Automated Tests Across All Services

Every module ships with an isolated automated test suite that runs without external network dependencies:

```bash
# 1. ETL Pipeline Tests (Pytest + PySpark inside Docker)
docker build -t job-market-etl-test ./etl
docker run --rm -w /app/etl --entrypoint pytest job-market-etl-test tests/

# 2. Notification Microservice Tests (Node.js native node:test)
cd notification-service && npm install && npm test && cd ..

# 3. Dashboard DuckDB & API Integration Tests (Node.js native node:test)
cd dashboard/server && npm install && npm test && cd ../..
```