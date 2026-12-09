# PySpark ETL Pipeline — User Events (Bronze → Silver → Gold)

Production-grade ETL pipeline that transforms raw JSON event logs into analytical Delta Lake tables, following the Medallion architecture (Bronze → Silver → Gold).

## Problem

A digital platform generates 50,000+ daily events (page_view, click, purchase, error, login...) stored as raw JSON in S3/ADLS. The analytics team needs clean, aggregated tables for:
- Business KPIs dashboards (DAU, GMV, conversion rate by country × platform)
- ML feature engineering (rolling 7-day activity windows per user)
- Data quality monitoring

## Architecture

```
Raw JSON (S3/ADLS)
       ↓
  [BRONZE] — raw ingestion, explicit schema, no transformation
       ↓
  [SILVER] — typed, deduplicated, normalized, JSON fields parsed
       ↓
  [GOLD] — aggregated metrics, rolling windows, business KPIs
       ↓
Delta Lake tables (partitioned by event_date)
```

## Key Design Decisions

| Decision | Why |
|---|---|
| Explicit `StructType` schema | Avoids double-scan of `inferSchema`; fails fast on type mismatch |
| `dropDuplicates(["event_id"])` | Idempotent pipeline — safe to re-run on failure/retry |
| `from_json` with `MapType` | Flexible properties field handles varying event schemas |
| `rowsBetween(-6, 0)` window | Counts 7 rows of actual activity, not 7 calendar days |
| Delta MERGE (UPSERT) | Incremental processing — reprocesses only new events |
| `partitionBy("event_date")` | Partition pruning: date-filtered queries scan 1 partition, not all |

## Results

| Layer | Rows | Notes |
|---|---|---|
| Bronze | 50,000 | Raw synthetic events (7-day window, 5 countries, 3 platforms) |
| Silver | ~50,000 | After dedup and null filtering |
| Gold — user_features | ~7,000 | Daily metrics + 7-day rolling window per user |
| Gold — business_kpis | ~105 | DAU / GMV / conversion by country × platform × date |

## Stack

- `PySpark` — distributed processing
- `delta-spark` — ACID transactions, time travel, schema evolution
- `Databricks` ready — annotated with `[DATABRICKS ONLY]` sections

## How to Run

```bash
git clone https://github.com/geovime1977/pyspark-etl-pipeline
cd pyspark-etl-pipeline
pip install -r requirements.txt
python pyspark_etl.py
```

For Databricks: paste cells directly into a notebook. The `SparkSession` already exists; uncomment the `[DATABRICKS ONLY]` section to write Delta tables.

## Production Extensions

- **Auto Loader** (`cloudFiles`) — incremental file ingestion from S3 with schema inference
- **Delta Live Tables (DLT)** — declarative pipeline with built-in data quality constraints
- **MLflow** — log data quality metrics as run artifacts
- **Databricks Jobs** — schedule daily ETL with dependency on upstream ingestion job

## Exemplos de Uso

### Instalação
```bash
uv venv && uv pip install -r requirements.txt
```

### Executar
```bash
# veja o README ou os arquivos principais do projeto
```

### Benchmark
<!-- TODO: adicionar métricas de desempenho -->

### Caso Real
<!-- TODO: adicionar caso real de aplicação -->
