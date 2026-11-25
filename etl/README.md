# Job Market ETL & Data Ingestion Observability

<p align="left">
  <a href="https://github.com/joaohb07/etl-job-market-pipeline" target="_blank">
    <img alt="GitHub Repository" src="https://badgen.net/badge/icon/Source%20Code?icon=github&label=GitHub&color=black" />
  </a>
  <img alt="Engine" src="https://badgen.net/badge/Apache%20Spark/PySpark%203.5?color=E25A1C" />
  <img alt="Architecture" src="https://badgen.net/badge/Data%20Lakehouse/Bronze%20%E2%9E%94%20Silver%20%E2%9E%94%20Gold?color=blue" />
  <img alt="Container" src="https://badgen.net/badge/Docker/Compose%20Scheduler?color=2496ED" />
  <img alt="Tests" src="https://badgen.net/badge/Pytest/10%2F10%20Passing?color=green" />
</p>

> **An automated, containerized Python & PySpark ETL pipeline** that ingests semi-structured job market listings and foreign-exchange reference rates from public REST APIs, enforces strict schemas and data quality gates across a **Medallion Architecture (`Bronze → Silver → Gold`)**, outputs partitioned **Parquet** datasets, and exposes structured execution telemetry and webhook alerts.

---

## System Architecture & Data Flow

The pipeline decouples raw ingestion from distributed transformation and observability, ensuring idempotent daily partitions and fault-tolerant execution inside a self-contained Docker runtime.

```mermaid
flowchart LR
    subgraph Sources ["External Public APIs"]
        Remotive["🌐 Remotive API<br/>(Remote Tech Jobs)"]
        Arbeitnow["🌐 Arbeitnow API<br/>(EU / Global Jobs)"]
        Frankfurter["💱 Frankfurter API<br/>(ECB FX Rates)"]
    end

    subgraph Extract ["1. Ingestion Layer (Python)"]
        Extractor["📥 extractor.py<br/>(Retry + Backoff HTTP Client)"]
    end

    subgraph Medallion ["2. Storage & PySpark Processing Engine"]
        Bronze[("🥉 Bronze Layer<br/>data/bronze/YYYY-MM-DD/*.jsonl<br/>(Immutable Raw JSON Lines)")]
        Spark["⚡ Apache Spark (PySpark)<br/>Schema Enforcement • Regex Parsing<br/>Broadcast FX Join • Deduplication"]
        DQ{"🛡️ Data Quality Gate<br/>(quality.py)"}
        Silver[("🥈 Silver Layer<br/>data/silver/jobs/<br/>(Partitioned Parquet)")]
        Gold[("🥇 Gold Layer<br/>top_skills & source_summary<br/>(Analytical Parquet)")]
    end

    subgraph Obs ["3. Observability & Alerting"]
        Metrics["📊 Telemetry JSON<br/>metrics/last_run.json"]
        Webhook["🔔 Webhook Notifier<br/>(Discord / Slack Alerts)"]
    end

    Remotive & Arbeitnow & Frankfurter --> Extractor
    Extractor --> Bronze
    Bronze --> Spark
    Spark --> DQ
    DQ -->|"Valid Records"| Silver
    Silver --> Gold
    Extractor & DQ -.-> Metrics
    Metrics -.->|"SUCCESS / FAILED"| Webhook
```

---

## Medallion Architecture Breakdown

| Layer | Format & Partitioning | Role & Engineering Purpose |
| :--- | :--- | :--- |
| **🥉 Bronze (Raw)** | `JSON Lines (.jsonl)` partitioned by `YYYY-MM-DD` | Persists exact upstream API payloads with zero mutation. Storing one JSON object per line enables native parallel ingestion in Spark (`spark.read.json`) and allows full historical reprocessing without re-querying external APIs. |
| **🥈 Silver (Curated)** | `Parquet` partitioned by `run_date` and `source` | Unifies heterogeneous job schemas into a single canonical contract (`SILVER_JOB_SCHEMA`). Applies deterministic SHA-256 `job_id` hashing, timestamp normalization, skill array sanitization, and EUR salary conversion. |
| **🥇 Gold (Analytical)** | `Parquet` partitioned by `run_date` | Pre-aggregated, business-ready tables (`top_skills` via `explode()` + `groupBy`, and `source_summary` with remote-work ratios and average EUR compensation) optimized for downstream BI or frontend dashboards. |

---

## ⚙️ Key Engineering & PySpark Decisions

1. **Explicit Schema Enforcement (Zero Blind Inference):**
   Instead of relying on expensive and error-prone `inferSchema=True` scans, every Bronze source (`REMOTIVE_JSONL_SCHEMA`, `ARBEITNOW_JSONL_SCHEMA`, `FX_RATES_JSONL_SCHEMA`) is read against explicit PySpark `StructType` definitions (`etl/src/schemas/job_schemas.py`), catching upstream contract drift early.
2. **Broadcast Hash Join for Currency Normalization:**
   Free-text salary ranges (e.g., `"$80k - $120k"`, `"€60,000 - €75,000"`, `"£55k"`) are extracted via Spark SQL regular expressions (`regexp_extract`) and joined against daily ECB exchange rates using `F.broadcast(fx_lookup)`. Broadcasting the compact FX lookup table eliminates shuffle overhead across Spark executors.
3. **Deterministic Idempotency:**
   Each record receives a deterministic surrogate key (`sha2(concat_ws("::", source, external_id), 256)`) paired with Spark's dynamic partition overwrite mode (`spark.sql.sources.partitionOverwriteMode=dynamic`), guaranteeing that re-running the pipeline for the same `run_date` never produces duplicate rows.
4. **Automated Data Quality Gates (`quality.py`):**
   Before writing to Silver, the validation layer audits every batch and records metrics:
   * **Completeness:** Drops records missing mandatory identifiers (`job_id`, `title`, `company`).
   * **Uniqueness:** Deduplicates records by `job_id`.
   * **Domain Consistency:** Sanitizes corrupted compensation ranges (e.g., `salary_min_eur > salary_max_eur` or values `<= 0`) to `NULL` rather than polluting aggregate salary averages, and aborts the run if zero valid rows remain.
5. **End-to-End Observability & Self-Contained Runtime:**
   * **Execution Telemetry (`metrics/last_run.json`):** Tracks stage durations (`duration_ms`, `transform_duration_ms`), per-source row counts, dropped/sanitized records, and final run status (`SUCCESS` / `FAILED`).
   * **Webhook Notifications (`notifier.py`):** Dispatches structured execution summaries and failure stack traces to Discord or Slack incoming webhooks.
   * **Containerized Scheduler:** Packaged with Python 3.11 and headless OpenJDK 17 in Docker, supporting both single-shot runs (`RUN_MODE=once`) and interval-based daemon scheduling (`RUN_MODE=scheduled`).

---

## Repository Structure

```text
etl-job-market-pipeline/
├── etl/
│   ├── src/
│   │   ├── extract/         # HTTP client with retry/backoff + JSONL Bronze writer
│   │   ├── schemas/         # Explicit PySpark StructType contracts (Bronze & Silver)
│   │   ├── transform/       # SparkSession builder, transformations & Data Quality checks
│   │   └── observability/   # Telemetry collector (last_run.json) & Webhook notifier
│   ├── tests/               # Pytest unit & integration suite with mocked APIs & shared Spark fixture
│   ├── pipeline.py          # End-to-end orchestrator (Extract ➔ Transform ➔ Notify)
│   ├── entrypoint.sh        # Container entrypoint supporting 'once' and 'scheduled' modes
│   ├── Dockerfile           # Python 3.11 + OpenJDK 17 runtime image
│   └── requirements.txt
├── data/                    # Shared volume for Bronze (.jsonl), Silver (.parquet), and Gold (.parquet)
├── metrics/                 # Shared volume for execution telemetry (last_run.json)
└── docker-compose.yml       # Service orchestration and environment configuration
```

---

## 🧪 Automated Testing

The test suite (`etl/tests/`) runs inside the containerized Spark environment using **Pytest** and `unittest.mock`, covering:
* **Extraction (`test_extractor.py`):** Inverse EUR exchange-rate math, multi-page JSONL persistence, telemetry tracking, and upstream `503` error propagation.
* **Transformations & Data Quality (`test_transformer.py`):** Skill array normalization, regex salary/currency parsing, duplicate/null filtering, invalid salary range sanitization, and end-to-end Parquet generation across Silver and Gold layers.
* **Observability (`test_notifier.py`):** Discord/Slack payload formatting, failure alert dispatch, and safe no-op behavior when `WEBHOOK_URL` is unset.