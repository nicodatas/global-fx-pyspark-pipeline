# Global FX Market Data Pipeline (REST API, PySpark, PostgreSQL 16)

[![FX PySpark Pipeline CI](https://github.com/nicodatas/global-fx-pyspark-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/nicodatas/global-fx-pyspark-pipeline/actions/workflows/ci.yml)

End-to-end batch data engineering pipeline ingesting **27 years of real European Central Bank (ECB) foreign-exchange rates** (`2000–2026`, **255,634 daily observations**) from the public [Frankfurter REST API](https://api.frankfurter.dev), transforming them through a **Medallion architecture in PySpark** (`Bronze -> Silver -> Gold`), enforcing automated data quality checks, and serving analytical tables via idempotent **PostgreSQL 16** upserts (`COPY + INSERT ... ON CONFLICT DO UPDATE`).

> **Real Data:** Unlike synthetic portfolio datasets, every record in this pipeline is real historical market data published by the European Central Bank (no API key required).

## Architecture

![Global FX Market Data Engineering Pipeline](assets/architecture-diagram.jpg)

## Pipeline Layers

1. **Bronze: Chunked REST Ingestion (`src/fx_pipeline/extract.py`):**
   - Extracts `/v1/currencies` and `/v1/{start}..{end}?base=USD` in calendar-year chunks using `requests` with exponential backoff retries (`429/5xx`) and timeouts.
   - Tracks an incremental watermark (`data/bronze/_state/watermark.json`) with a 3-day revision lookback (`--incremental`) so daily runs only fetch new/updated dates and merge cleanly into the active year partition.
   - Writes atomic JSON partitions (`data/bronze/fx_rates/year=YYYY/fx_rates.json`) and skips unchanged payloads via SHA-256 checksums (`--force` to override).
2. **Silver: PySpark Cleaning & Schema Enforcement (`src/fx_pipeline/spark_transform.py`):**
   - Applies explicit PySpark `StructType` schemas with `DecimalType(18, 6)` precision (no `inferSchema`).
   - Filters non-positive rates, deduplicates on `(rate_date, base_currency, currency_code)` via `ROW_NUMBER()`, backfills retired historical ECB currencies into `dim_currencies`, and writes Hive-partitioned Parquet (`rate_year=YYYY`).
3. **Gold: PySpark Window Analytics & Quality Gate (`spark_transform.py`, `quality.py`):**
   - **`gold_fx_daily_metrics`:** computes daily return `%` (`lag`), 7-day & 30-day moving averages (`rowsBetween`), 30-day rolling volatility (`stddev_samp`), 52-week rolling high/low, 30-day z-score, and `is_shock_day` (`|z_score_30d| >= 3.0` and `|daily_return_pct| >= 1.0%`).
   - **`gold_fx_monthly_summary`:** broadcast-joins `dim_currencies` for regional grouping (`LATAM`, `Europe`, `North America`, `Asia-Pacific`, `EMEA`) and aggregates chronological `open_rate`, `close_rate`, `avg_rate`, `min_rate`, `max_rate`, `monthly_return_pct`, and `shock_days_count`.
   - **16 Data Quality Checks (`quality.py`):** verifies non-empty tables, zero null keys, positive rates, composite uniqueness, Silver-to-Gold row parity, referential integrity against `dim_currencies`, and rolling/monthly bounds before loading PostgreSQL.
4. **Serving Layer: PostgreSQL 16 (`src/fx_pipeline/load_postgres.py`, `sql/`):**
   - Applies [sql/schema.sql](sql/schema.sql) (primary keys, foreign keys, check constraints, and partial shock index).
   - Bulk-loads into temporary staging tables via `psycopg` `COPY` and executes atomic `INSERT ... ON CONFLICT DO UPDATE` upserts, plus audit tracking in `meta_pipeline_runs`.
   - Ready-to-run analytical SQL queries in [sql/analytics_queries.sql](sql/analytics_queries.sql).

---

## Verified Real-Data Run (`2000-01-03` to `2026-12-11`)

Running the full 27-year historical extraction and PySpark Medallion pipeline:

- **Bronze extracted:** `28` JSON files (`27` yearly partitions + currency catalog), **`255,634`** raw FX observations
- **Silver (`silver_fx_rates`):** **`255,634`** cleaned rows across **`45`** currencies (`30` active + `15` legacy ECB currencies)
- **Gold Daily (`gold_fx_daily_metrics`):** **`255,634`** rows | **`1,326`** currency shock days detected
- **Gold Monthly (`gold_fx_monthly_summary`):** **`12,012`** currency-month rows
- **Data Quality Gate:** **`16/16`** checks passed (`0` failures)

### Top 5 Real Historical FX Shock Days Detected by PySpark

| Date | Currency | Rate (per 1 USD) | Daily Move (%) | 30-Day Z-Score | Historical Macro Event |
| :--- | :--- | ---: | ---: | ---: | :--- |
| `2005-07-21` | `CNY` | `8.1100` | `-2.01%` | `-5.29` | China ends decade-long 8.28 USD peg (2005 Yuan revaluation) |
| `2002-02-12` | `ARS` | `2.0150` | `+101.68%` | `+5.29` | Argentina exits Convertibility (1:1 peso-dollar float) |
| `2015-12-18` | `ARS` | `13.5500` | `+38.11%` | `+5.29` | Argentina lifts currency controls (*cepo cambiario*) |
| `2001-02-22` | `TRY` | `1.1595` | `+69.85%` | `+5.29` | 2001 Turkish currency crisis & free float |
| `2003-06-17` | `DZD` | `37.9900` | `-51.63%` | `-5.29` | Historical ECB Algerian Dinar rate adjustment |

---

## Scope & Design Trade-Offs

- **Why PySpark at 255K rows:** 255,634 daily rows do not require distributed Spark — DuckDB or pandas could process this volume faster on a single laptop. PySpark was chosen deliberately to practice production Spark patterns (explicit `StructType` schemas, `DecimalType(18, 6)` precision, partitioned window functions, `broadcast` joins, and Hive-partitioned Parquet) with local JVM + CI execution at `$0` cloud cost.
- **What changes at larger scale:** Moving from local `local[*]` to a multi-node cluster (EMR / Databricks), writing directly to cloud object storage (S3 / Delta Lake) instead of local Parquet, and scoping PostgreSQL loads to changed `rate_year` partitions rather than re-upserting the full 27-year history.

---

## Real Issues Hit & Engineering Fixes

- **Legacy retired ECB currencies breaking referential integrity:** Backfilling 27 years back to 2000 surfaced 15 currencies no longer returned by `/v1/currencies` (such as `ARS`, `HRK`, `RUB`, `BGN`, `CYP`, `GRD`, `LVL`, `LTL`, `MTL`, `SIT`, `SKK`). Added an explicit legacy dimension backfill in `spark_transform.py` so zero historical facts are dropped or orphaned.
- **Cross-partition Parquet `DECIMAL` precision drift (`IDR > 10,000`):** In early partitions (`year=2000`), inferred decimals fit in `DECIMAL(10, 6)`, while by 2024 Indonesian Rupiah (`IDR`) exceeded `16,000` (`DECIMAL(11, 6)`), causing PyArrow multi-partition reads to fail with `Decimal value does not fit in precision 10`. Fixed by mapping Spark's `StructType` directly to an explicit `pa.Schema` (`pa.decimal128(18, 6)`).
- **Pegged currencies triggering false-positive z-score shocks:** Tightly pegged currencies (like `CNY` in `2000–2005`) had near-zero 30-day volatility (`~0.0002%`), causing `0.0012%` rounding ticks to flag `|z| = 5.8`. Requiring both statistical significance (`|z_score_30d| >= 3.0`) and economic materiality (`|daily_return_pct| >= 1.0%`) eliminated pegged noise and surfaced genuine macro shocks.
- **PySpark 3.5 on Python 3.12 (`distutils`) & Windows `HADOOP_HOME`:** Avoided `df.toPandas()` (which imports removed stdlib `distutils` on Python 3.12) and implemented a cross-platform Parquet writer that uses native Spark `df.write.partitionBy().parquet()` on Linux/Docker/CI and explicit-schema PyArrow on Windows when `HADOOP_HOME` is unset.

---

## Repository Layout

```text
global-fx-pyspark-pipeline/
├── src/fx_pipeline/
│   ├── config.py                # CLI & environment configuration
│   ├── extract.py               # Frankfurter REST API client (retries, chunking, watermark, SHA-256)
│   ├── spark_transform.py       # PySpark Medallion job (Silver + Gold Window Functions)
│   ├── quality.py               # 16 automated Silver/Gold data quality checks
│   ├── load_postgres.py         # PostgreSQL 16 bulk COPY + ON CONFLICT upsert loader
│   └── pipeline.py              # End-to-end CLI orchestrator
├── sql/
│   ├── schema.sql               # PostgreSQL 16 DDL, constraints, indexes, audit table
│   └── analytics_queries.sql    # Analytical SQL queries (shocks, regional volatility, cumulative FX change)
├── tests/                       # pytest unit, PySpark JVM, quality, and PostgreSQL 16 integration tests
├── assets/architecture-diagram.jpg
├── Dockerfile                   # Python 3.12 + OpenJDK 17 + PySpark
├── docker-compose.yml           # PostgreSQL 16 + pipeline container
└── .github/workflows/ci.yml     # 3-stage CI: PySpark tests -> live PostgreSQL 16 E2E -> Docker build
```

---

## Quickstart

### 1. Local Mode (Requires Python 3.11+ & Java 17)

```bash
uv sync --all-extras

# Run unit, quality & real PySpark JVM tests
uv run pytest -v -m "not postgres"

# Run full historical pipeline (2000-present, ~255k real ECB rows)
uv run python -m fx_pipeline.pipeline --start-date 2000-01-01

# Daily incremental update (uses saved watermark with 3-day lookback)
uv run python -m fx_pipeline.pipeline --incremental
```

### 2. Full Stack with PostgreSQL 16 (Docker Compose)

```bash
docker compose up --build

# Run analytical queries against PostgreSQL 16
docker compose exec postgres psql -U fx_user -d fx_warehouse -f /opt/sql/analytics_queries.sql
```

## Author

Nicolas Romero - [GitHub](https://github.com/nicodatas) | [LinkedIn](https://linkedin.com/in/nicolasromero-data)
