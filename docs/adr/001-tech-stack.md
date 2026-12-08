# ADR-001: Core Technology Stack & Lakehouse Architecture

- **Status:** Accepted
- **Date:** 2026-12-08
- **Owner:** Data Engineering Team

---

## 1. Context

**Vietnam TechMarket & Ghost-Job Radar** requires an end-to-end Data Engineering platform that:
1. Ingests daily IT job postings across Vietnam (covering SMEs, outsourcing firms, and product/enterprise companies) plus global remote benchmarks.
2. Tracks daily posting lifecycles (new postings, salary edits, closures, reposts) to classify jobs into 4 truth labels (`Active Hiring`, `Evergreen / Talent Pool`, `Suspected Ghost Job`, `Confirmed Zombie Job`).
3. Delivers both analytical dashboards and near real-time job/pipeline alerts.
4. Runs **100% locally via Docker Compose on a 16GB RAM developer laptop** with near-zero cloud cost, while remaining portable to cloud warehouses (BigQuery / Snowflake / Databricks) if scaled.

---

## 2. Decision

We adopt a **100% Open-Source Medallion Lakehouse + Event-Driven Alerting** stack:

| Layer | Selected Technology | Role |
| :--- | :--- | :--- |
| **Package & Repo Hygiene** | `uv`, `Makefile`, `pre-commit`, `ruff`, `pytest`, `sqlfluff` | Fast reproducible environments, automated linting, unit testing |
| **Containerization** | Docker & Docker Compose | Single-command local infrastructure (`make up`) |
| **Ingestion** | Python (`httpx`, `pydantic`, `tenacity`, `pyyaml`) | Modular extractors, polite rate limiting, retries, schema validation, quarantine routing |
| **Bronze Storage** | **MinIO** (S3-compatible) | Immutable raw Parquet partitioned by `source=<name>/dt=<YYYY-MM-DD>` |
| **Compute & Warehouse** | **DuckDB** (with **PostgreSQL** for Airflow/Metabase metadata) | Fast, lightweight in-process OLAP querying directly over Parquet/S3 |
| **Transformation & Modeling** | **dbt Core** (`dbt-duckdb`) | Silver/Gold SQL modeling, **SCD Type 2** (`dbt snapshot`), data lineage & docs |
| **Streaming / Event Bus** | **Redpanda** (Kafka API compatible) | Lightweight real-time event streaming (`vn_new_job_events`) |
| **Orchestration** | **Apache Airflow** | Daily scheduling, dependency management, retries, backfills |
| **Data Quality** | **dbt tests** + **Soda Core** | Freshness, volume anomaly, salary sanity, and schema drift quality gates |
| **BI & Alerting** | **Metabase** + **Telegram / Discord Bot** | Interactive market/salary/ghost-job dashboards & instant alerts |
| **CI/CD** | **GitHub Actions** | Automated `ruff`, `pytest`, `sqlfluff`, and `dbt build --target ci` on every PR |

---

## 3. Architecture Trade-offs & Rationale

### 3.1. Hybrid Multi-Source Strategy (VN Job Boards + Remote APIs + Direct ATS) vs. ATS-Only
- **Why not ATS-only?** Relying solely on Greenhouse/SmartRecruiters requires manually discovering tokens and mainly captures large product/enterprise firms where classic repost-heavy Ghost Jobs are rare.
- **Why Hybrid?** Combining broad VN boards (**VietnamWorks** + **Saramin/TopDev**) and global remote APIs (**Remotive**) yields thousands of daily IT postings across SMEs and outsourcing firms, while **11 verified Direct ATS boards** (`config/vn_companies.yml`) serve as the **Source of Truth** to prove **Confirmed Zombie Jobs** (closed on ATS > 7 days, still active on third-party boards).

### 3.2. DuckDB + MinIO (Parquet) vs. Apache Spark
- **Data volume:** Tens of thousands of job postings per month fit comfortably within hundreds of MBs to a few GBs.
- **Why DuckDB + MinIO?** DuckDB reads/writes Parquet on S3/MinIO at high speed without the memory overhead of a JVM/Spark cluster on a 16GB laptop. Because all transformation logic lives in **dbt SQL**, migrating the compute engine to BigQuery, Snowflake, or Spark SQL later requires minimal refactoring.

### 3.3. Redpanda vs. Apache Kafka
- **Why Redpanda?** 100% Kafka API compatible (standard Python Kafka clients work unchanged) but written in C++ with **no ZooKeeper and no JVM**, cutting RAM usage dramatically in local Docker Compose.

### 3.4. Separating Immutable Bronze (MinIO) from Silver/Gold (dbt)
- **Why decouple Ingestion from Transformation?** Keeping raw source payloads immutable in Bronze guarantees **reproducibility and idempotent backfills**: whenever we expand `skills_taxonomy.csv`, fix a Vietnamese salary parsing edge case, or refine Ghost Job weights, we can re-run dbt from Bronze without re-scraping upstream APIs.

### 3.5. dbt Snapshots (SCD Type 2) + 3-Day Grace Period
- **Why SCD Type 2?** Detecting reposts, salary edits, and open duration requires historical state tracking per `job_fingerprint`.
- **Why a 3-day grace period + Soda Volume Gate?** Prevents transient API outages from falsely marking active jobs as `closed` and inflating `repost_count` the next day.

---

## 4. Consequences

### Positive
- Entire end-to-end stack runs locally at **$0 cost** on standard developer hardware.
- Clean separation of concerns (Ingestion → Bronze → Silver/Gold → Serving) mirrors production modern data stacks.
- High portability: SQL-first dbt models and S3-compatible MinIO storage allow straightforward cloud migration.

### Risks & Mitigations
- **Upstream API changes (Schema Drift):** Mitigated by `docs/data-contract.md`, strict Pydantic validation, quarantine routing, and Soda Core checks.
- **Single-node DuckDB concurrency:** Mitigated by scheduling sequential batch writes via Airflow and serving Metabase from clean Gold tables (or syncing Gold marts to PostgreSQL if concurrent BI queries grow).
- **Local Docker RAM pressure:** Mitigated by starting with a minimal Vertical Slice (`MinIO` + `DuckDB`) in Week 1 and adding Airflow, Redpanda, and Metabase incrementally.
