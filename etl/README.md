# Job Market ETL & Data Ingestion Observability

<p align="left">
  <a href="https://github.com/joaohb07/etl-job-market-pipeline" target="_blank">
    <img alt="GitHub Repository" src="https://badgen.net/badge/icon/Source%20Code?icon=github&label=GitHub&color=black" />
  </a>
  <img alt="Engine" src="https://badgen.net/badge/Apache%20Spark/PySpark%203.5?color=E25A1C" />
  <img alt="Architecture" src="https://badgen.net/badge/Data%20Lakehouse/Bronze%20%E2%9E%94%20Silver%20%E2%9E%94%20Gold?color=blue" />
  <img alt="Container" src="https://badgen.net/badge/Docker/Self-Contained%20Runtime?color=2496ED" />
  <img alt="Tests" src="https://badgen.net/badge/Pytest/10%2F10%20Passing?color=green" />
</p>

> **An automated, containerized Python & PySpark ETL pipeline** (`etl/`) that ingests semi-structured job market listings and foreign-exchange reference rates from public REST APIs, enforces strict schemas and data quality gates across a **Medallion Architecture (`Bronze → Silver → Gold`)**, outputs partitioned **Parquet** datasets, and exposes structured execution telemetry and event/webhook alerts.

---

## System Architecture & Data Flow

The ETL engine decouples raw HTTP ingestion from distributed PySpark transformation and observability, ensuring idempotent partitions, automatic stale snapshot cleanup, and fault-tolerant execution inside a self-contained Docker runtime.

```mermaid
flowchart TD
    subgraph Sources ["External Public APIs"]
        Remotive["🌐 Remotive API<br/>(Remote Tech Jobs)"]
        Arbeitnow["🌐 Arbeitnow API<br/>(EU / Global Jobs)"]
        Frankfurter["💱 Frankfurter API<br/>(ECB FX Rates)"]
    end

    subgraph Extract ["1. Ingestion Layer (Python)"]
        Extractor["📥 extractor.py<br/>(Retry/Backoff Client + Snapshot Pruning)"]
    end

    subgraph Medallion ["2. Storage & PySpark Processing Engine"]
        Bronze[("🥉 Bronze Layer<br/>data/bronze/<run_timestamp>/*.jsonl<br/>(Immutable Raw JSON Lines)")]
        Spark["⚡ Apache Spark (PySpark)<br/>Schema Enforcement • Regex Parsing<br/>Broadcast FX Join • Deduplication"]
        DQ{"🛡️ Data Quality Gate<br/>(quality.py)"}
        Silver[("🥈 Silver Layer<br/>data/silver/jobs/<br/>(Partitioned Parquet)")]
        Gold[("🥇 Gold Layer<br/>top_skills & source_summary<br/>(Analytical Parquet)")]
    end

    subgraph Obs ["3. Observability & Alerting"]
        Metrics["📊 Telemetry JSON<br/>metrics/last_run.json"]
        Notifier["🔔 Alert Dispatcher (notifier.py)<br/>Event Bus HTTP POST / Discord & Slack Webhooks"]
    end

    Remotive & Arbeitnow & Frankfurter --> Extractor
    Extractor --> Bronze
    Bronze --> Spark
    Spark --> DQ
    DQ -->|"Valid Records"| Silver
    Silver --> Gold
    Extractor & DQ -.-> Metrics
    Metrics -.->|"SUCCESS / FAILED"| Notifier
```

---

## Medallion Architecture Breakdown

| Layer | Format & Partitioning | Role & Engineering Purpose |
| :--- | :--- | :--- |
| **🥉 Bronze (Raw)** | `JSON Lines (.jsonl)` under `data/bronze/<run_timestamp>/` | Persists exact upstream API payloads with zero mutation. Storing one JSON object per line enables native parallel ingestion in Spark (`spark.read.json`), while previous run snapshots are automatically pruned upon successful extraction to bound local disk usage. |
| **🥈 Silver (Curated)** | `Parquet` partitioned by `run_date` and `source` | Unifies heterogeneous job schemas into a single canonical contract (`SILVER_JOB_SCHEMA`). Applies deterministic 16-character SHA-256 `job_id` hashing, ISO timestamp normalization, skill array deduplication, and EUR salary conversion. |
| **🥇 Gold (Analytical)** | `Parquet` partitioned by `run_date` | Pre-aggregated, business-ready analytical tables (`top_skills` via `explode()` + `groupBy`, and `source_summary` with remote-work ratios and average EUR compensation) optimized for downstream APIs and dashboards. |

---

## Key Engineering & PySpark Decisions

1. **Explicit Schema Enforcement (Zero Blind Inference):**
   Instead of relying on expensive and error-prone `inferSchema=True` scans, every Bronze source (`REMOTIVE_RAW_SCHEMA`, `ARBEITNOW_RAW_SCHEMA`, `FX_RATES_RAW_SCHEMA`) is read against explicit PySpark `StructType` definitions (`src/schemas/job_schemas.py`), catching upstream contract drift early.
2. **Broadcast Hash Join for Currency Normalization:**
   Free-text salary ranges (e.g., `"$80k - $120k"`, `"€60,000 - €75,000"`, `"£55k"`) are parsed via `parse_salary_string` (`regexp_extract` / Python UDF) and joined against daily ECB exchange rates (`to_eur_rate`) using `F.broadcast(fx_lookup)`. Broadcasting the compact FX lookup table eliminates shuffle overhead across Spark executors.
3. **Deterministic Idempotency:**
   Each record receives a deterministic 16-character surrogate key (`substring(sha2(concat_ws("::", source, external_id), 256), 1, 16)`) paired with Spark's dynamic partition overwrite mode (`spark.sql.sources.partitionOverwriteMode=dynamic`), guaranteeing that re-running the pipeline for the same `run_date` never produces duplicate rows.
4. **Automated Data Quality Gates (`quality.py`):**
   Before writing to Silver, the validation layer audits every batch and records metrics in `ValidationReport`:
   * **Completeness:** Drops records missing mandatory identifiers (`job_id`, `title`, `company`).
   * **Uniqueness:** Deduplicates records by `job_id`.
   * **Domain Consistency:** Sanitizes corrupted compensation ranges (e.g., `salary_min_eur > salary_max_eur` or values `<= 0`) to `NULL` rather than polluting aggregate salary averages, and aborts the run if zero valid rows remain.
5. **End-to-End Observability & Dual-Channel Alerting:**
   * **Execution Telemetry (`metrics/last_run.json`):** Tracks stage durations (`duration_ms`, `transform_duration_ms`, `total_pipeline_duration_ms`), per-source row counts, dropped/sanitized records, and final run status (`SUCCESS` / `FAILED`).
   * **Event Bus & Webhook Notifications (`notifier.py`):** Publishes structured JSON telemetry events to an internal `EVENT_BUS_URL` (e.g., the notification microservice) and/or dispatches formatted execution summaries and failure stack traces directly to Discord or Slack incoming webhooks (`WEBHOOK_URL`).
   * **Containerized Scheduler (`entrypoint.sh`):** Packaged with Python 3.11 and headless OpenJDK 17 in Docker, supporting both single-shot runs (`RUN_MODE=once`) and interval-based daemon scheduling (`RUN_MODE=scheduled`).

---

## ETL Directory Structure

```text
etl/
├── src/
│   ├── extract/
│   │   └── extractor.py         # Resilient HTTP client (retry/backoff), JSONL Bronze writer & snapshot pruning
│   ├── schemas/
│   │   └── job_schemas.py       # Explicit PySpark StructType contracts (Bronze & Silver layers)
│   ├── transform/
│   │   ├── spark_session.py     # Local SparkSession builder with dynamic partition overwrite config
│   │   ├── transformer.py       # Bronze-to-Silver normalization, FX broadcast join & Gold aggregations
│   │   └── quality.py           # Completeness, deduplication & salary range validation gates
│   └── observability/
│       ├── metrics.py           # PipelineMetrics collector & atomic JSON persistence (last_run.json)
│       └── notifier.py          # Event bus & Discord/Slack webhook payload builder and dispatcher
├── tests/
│   ├── conftest.py              # Session-scoped local PySpark fixture (UTC, UI disabled)
│   ├── test_extractor.py        # FX rate inversion, JSONL persistence, snapshot pruning & HTTP error tests
│   ├── test_transformer.py      # Skill normalization, salary regex parsing, DQ gates & end-to-end Parquet tests
│   └── test_notifier.py         # Discord/Slack formatting, failure alert dispatch & unset endpoint no-op tests
├── pipeline.py                  # End-to-end orchestrator (Extract ➔ Transform ➔ Persist Metrics ➔ Notify)
├── entrypoint.sh                # Container entrypoint supporting 'once' and 'scheduled' execution modes
├── Dockerfile                   # Python 3.11-slim + default-jre-headless (OpenJDK 17) runtime image
├── requirements.txt             # Pinned Python dependencies (pyspark, requests, pytest)
└── README.md                    # ETL module architecture & testing documentation
```

---

## Automated Testing

The test suite (`etl/tests/`) uses **Pytest** and `unittest.mock` to validate HTTP extraction, PySpark transformations, data quality enforcement, and observability notifications without making external network calls.

### Option 1: Run Inside Docker (Recommended — Includes OpenJDK 17)

Because PySpark requires a Java Runtime Environment (JDK 17+) to spawn its local JVM gateway, running the test suite inside the ETL container guarantees an identical environment out of the box:

```bash
# From the repository root (etl-job-market-pipeline/)
docker build -t job-market-etl-test ./etl
docker run --rm -w /app/etl --entrypoint pytest job-market-etl-test tests/
```

### Option 2: Run Natively on Host Machine

Ensure **OpenJDK 17** (`java -version`) and Python 3.11+ are installed locally, then activate your virtual environment inside `etl/`:

```bash
cd etl
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# Execute the full test suite
pytest tests/
```

### Test Coverage Breakdown

* **`tests/test_extractor.py`:** Validates EUR-base FX rate inversion (`fetch_fx_rates`), multi-source JSONL persistence, automatic cleanup of stale Bronze directories, telemetry counter updates, and upstream `503` HTTP error propagation.
* **`tests/test_transformer.py`:** Tests string trimming, lowercase skill deduplication, 16-char SHA-256 deterministic key generation (`transform_remotive`), currency/k-suffix regex extraction (`parse_salary_string`), mandatory field/duplicate/inverted-salary quality gates (`validate_and_clean_silver`), and end-to-end Silver & Gold Parquet materialization (`run_transformation`).
* **`tests/test_notifier.py`:** Verifies Discord (`content`) vs. Slack (`text`) payload formatting, failure alert dispatch, and safe no-op execution when neither `EVENT_BUS_URL` nor `WEBHOOK_URL` is configured.