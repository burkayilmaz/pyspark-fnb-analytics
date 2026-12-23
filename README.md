# pyspark-fnb-analytics

[![CI](https://github.com/burkayilmaz/pyspark-fnb-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/burkayilmaz/pyspark-fnb-analytics/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-4.x-E25A1C?logo=apachespark&logoColor=white)
![Parquet](https://img.shields.io/badge/Storage-Parquet-50C878)
![License](https://img.shields.io/badge/License-MIT-green)

PySpark lakehouse pipeline for a multi-venue food & beverage group. It generates
deterministic synthetic POS data, builds **bronze → silver → gold** Parquet layers and
produces analytics marts for **menu engineering**, **customer RFM**, **hourly demand** and
**daily revenue trends** — all locally with zero cloud cost.

## Why this project

A bar/restaurant group needs reliable answers to operational questions:

- Which menu items are **Stars**, **Plowhorses**, **Puzzles** or **Dogs** at each venue?
- Which customers are **Champions**, **At Risk** or **Lost**?
- When are the peak demand slots per venue (for staffing and prep)?
- How is daily net revenue trending (day-over-day growth, 7-day rolling revenue)?
- What data quality problems exist in the raw POS exports?

The repo uses a deterministic synthetic F&B dataset inspired by real bar/restaurant
operations. The data intentionally contains messy, realistic quality issues — duplicate
exports, voided/refunded lines, malformed timestamps, unknown keys, inconsistent casing —
so the silver layer has meaningful cleaning, deduplication and quarantine work to do.

## Architecture

```mermaid
flowchart LR
    GEN["Synthetic POS generator<br/>(seeded, deterministic)"] --> RAW[("data/raw<br/>venues, menu_items,<br/>orders, order_items CSV")]
    RAW -->|"explicit schemas<br/>ingest metadata"| BRONZE[("bronze/<br/>typed Parquet")]
    BRONZE -->|"clean, dedupe, normalize,<br/>validate, quarantine"| SILVER[("silver/orders, order_items<br/>partitioned by year/month<br/>+ silver/_rejected/*")]
    SILVER -->|"joins + aggregations<br/>+ window functions"| GOLD[("gold/<br/>daily_venue_revenue<br/>menu_engineering<br/>customer_rfm<br/>hourly_demand")]
```

Detailed layer contracts, schemas, quality rules and Databricks mapping:
[`docs/architecture.md`](docs/architecture.md) and
[`docs/databricks-mapping.md`](docs/databricks-mapping.md).

## Tech stack

| Layer | Tool / approach |
|---|---|
| Language | Python 3.12 |
| Processing | PySpark 4.3 (local mode, Java 21) |
| Storage | CSV raw exports → Parquet bronze/silver/gold (Snappy) |
| Lakehouse patterns | Explicit schemas, medallion layers, partitioned silver tables, quarantine tables |
| Analytics | Window functions (`lag`, rolling `sum`, `ntile`, `row_number`, `percentile_approx`) |
| Testing | pytest (17 tests: unit + Spark integration), Ruff, GitHub Actions CI |

## Data generator

`fnb-pipeline generate` writes deterministic CSVs (default run: **50,000 orders over 90
days** across 3 venues and 32 menu items):

| File | Rows (default run, incl. injected issues) | Notes |
|---|---:|---|
| `venues.csv` | 3 | Harbour Bar (Dublin), Anatolia Kitchen (Ankara), Rooftop 33 (Istanbul) |
| `menu_items.csv` | 32 | 8 categories, price/cost/prep time; weights encode menu archetypes |
| `orders.csv` | 50,310 | Venue, timestamp, channel, table size, server, loyalty customer, payment |
| `order_items.csv` | 129,947 | Line items with quantity, unit price, discount, status |

Each venue has its own category mix (a bar leans beer/cocktails, a kitchen leans mains).
Weekdays/weekends, lunch/dinner peaks, happy-hour drink discounts and loyalty customers
(35% of orders from a pool of 2,000) are simulated. The generator then injects realistic
POS issues: exact duplicate rows, `VOID`/`REFUND` lines, invalid timestamps, unknown
venue/item keys, blank order IDs, invalid discounts and messy casing/whitespace.

## Lakehouse layers

### Bronze — raw fidelity

Reads every CSV with an explicit schema and writes Parquet with `_ingest_date`,
`_ingested_at` and `_source_file` metadata. Timestamps stay as strings so malformed values
are not lost to silent coercion.

### Silver — trusted rows + quarantine

- Normalizes channels/payment methods, trims/case-normalizes categories and statuses.
- Parses timestamps with ANSI-safe `try_to_timestamp`; invalid values become null and are
  rejected with an explicit `rejection_reason`.
- Deduplicates exact duplicate orders on `order_id` and duplicate lines on
  `(order_id, line_id)`.
- Enforces referential integrity: orders must reference a known venue; order items must
  reference a valid order and menu item.
- Rejects non-`COMPLETED` lines, zero/negative quantities, negative prices and invalid
  discount percentages.
- Writes valid `orders` and `order_items` partitioned by `order_year`/`order_month`, and
  invalid rows to `silver/_rejected/{orders,order_items}` instead of silently dropping them.

### Gold — analytics marts

| Mart | Grain | Highlights |
|---|---|---|
| `daily_venue_revenue` | venue × day | Orders, covers, gross/net revenue, gross profit, avg ticket; `lag` day-over-day growth and 7-calendar-day rolling revenue (`rangeBetween`) |
| `menu_engineering` | venue × menu item | Units, popularity %, unit profit, margin, venue-median thresholds, **Star / Plowhorse / Puzzle / Dog** classification, revenue rank |
| `customer_rfm` | loyalty customer | Recency, frequency, monetary value, avg ticket, 1–5 RFM scores via `ntile`, segment labels (`Champions`, `Loyal`, `At Risk`, `Lost`, `Promising`, `Needs Attention`) |
| `hourly_demand` | venue × weekday × hour | Order counts, avg covers/ticket, revenue share within venue (`sum` window), peak-slot rank (`row_number`) |

Order-level financials are aggregated **before** joining to orders to prevent fan-out and
double-counting.

## Sample results (default run, seed 42)

Pipeline totals after cleaning: **50,000 valid orders**, **127,633 valid order items**,
**1,901,585.27 net revenue**, **1,259,187.87 gross profit** (gross revenue 1,958,837.20,
discounts 57,251.93). Quarantined: **60 orders** and **1,038 order items**.

### Menu engineering — classification counts per venue

| Venue | Star | Plowhorse | Puzzle | Dog |
|---|---:|---:|---:|---:|
| Harbour Bar | 6 | 10 | 10 | 6 |
| Anatolia Kitchen | 9 | 6 | 7 | 10 |
| Rooftop 33 | 6 | 10 | 10 | 6 |

Examples at **Harbour Bar**: Star = Signature Negroni (5,627 units, 9.79 unit profit,
75,359.20 net revenue); Plowhorse = Draft Lager (9,928 units, 2.41 unit profit);
Puzzle = Lamb Shank (807 units, 17.21 unit profit); Dog = Prosecco Glass (1,417 units,
5.79 unit profit).

### Customer RFM (2,000 loyalty customers)

| Segment | Customers | Avg recency (days) | Avg frequency | Avg monetary |
|---|---:|---:|---:|---:|
| Loyal | 528 | 3.7 | 10.0 | 366.30 |
| Lost | 431 | 20.5 | 5.7 | 213.80 |
| At Risk | 369 | 15.1 | 10.1 | 388.60 |
| Champions | 303 | 1.4 | 11.9 | 488.60 |
| Promising | 233 | 1.6 | 6.1 | 239.10 |
| Needs Attention | 136 | 6.0 | 6.1 | 235.10 |

### Demand peaks

All three venues peak on **Saturday at 20:00**: Anatolia Kitchen (638 orders, 28,069.30
net revenue), Harbour Bar (590 orders, 22,240.61), Rooftop 33 (288 orders, 11,585.34).

## Quick start

Requirements: **Python 3.12** and **Java 17 or 21** (tested with OpenJDK 21).

```bash
make setup                      # python3.12 venv + pip install -e ".[dev]"
make run                         # generate 50k orders + bronze -> silver -> gold
# faster small run / reuse existing raw CSVs:
.venv/bin/fnb-pipeline run-all --orders 3000 --days 30
.venv/bin/fnb-pipeline run-all --skip-generate
```

Individual stages are available as `fnb-pipeline generate`, `bronze`, `silver`, `gold`
(or `make generate|bronze|silver|gold`). Data is written under `data/` by default; override
with `--data-dir` or `FNB_DATA_DIR`.

Inspect the gold marts:

```bash
.venv/bin/python - <<'PY'
from pyspark.sql import SparkSession
spark = SparkSession.builder.master("local[*]").appName("inspect").getOrCreate()
(
    spark.read.parquet("data/gold/menu_engineering")
    .filter("menu_classification = 'Star'")
    .orderBy("net_revenue", ascending=False)
    .select("venue_name", "item_name", "units_sold", "unit_profit", "net_revenue")
    .show(5, truncate=False)
)
spark.stop()
PY
```

## Testing

```bash
make test                        # 17 pytest tests (unit + Spark integration)
make lint                        # Ruff
```

Coverage highlights:

- **Generator:** deterministic output for a fixed seed, manifest counts, injected quality
  issues present.
- **Bronze:** typed Parquet, metadata columns, missing-raw error handling.
- **Silver:** channel/payment normalization, dedupe, every quarantine reason, referential
  checks, end-to-end partitioned silver build with rejected tables.
- **Gold:** revenue/profit math, 7-day rolling and day-over-day growth windows, four
  menu-engineering quadrants, hourly shares/peak rank, RFM score ordering and segments.
- **Integration & CLI:** `run-all` on a generated sample verifies all layers, rolling-window
  math, score ranges, revenue-share sums and reject availability; CLI generate smoke test.

CI (GitHub Actions) sets up Python 3.12 + Java 21, runs Ruff, the full pytest suite and a
CLI smoke test on a small synthetic dataset for every push and pull request.

## Project structure

```text
.
├── src/fnb_pipeline/
│   ├── generate.py             # deterministic synthetic POS generator + issue injection
│   ├── schemas.py              # explicit Spark schemas for raw CSVs
│   ├── spark.py                # local SparkSession factory
│   ├── bronze.py               # CSV -> typed Parquet with ingest metadata
│   ├── silver.py               # clean, dedupe, validate, quarantine, partition
│   ├── gold.py                 # 4 analytics marts with joins + window functions
│   ├── pipeline.py             # bronze -> silver -> gold runner with timings
│   ├── cli.py                  # `fnb-pipeline` command
│   └── config.py               # env-driven data lake paths
├── tests/                      # generator, bronze, silver, gold, pipeline/CLI tests
├── docs/
│   ├── architecture.md         # schemas, quality rules, design decisions
│   └── databricks-mapping.md   # how to lift this to Databricks / Delta Lake
├── .github/workflows/ci.yml    # Ruff + Spark tests + CLI smoke test
├── Makefile                    # setup / generate / run / test shortcuts
└── pyproject.toml
```

## Design decisions

- **Synthetic but honest data:** no PII or licensing issues, fully reproducible by seed,
  and known quality defects let tests assert exact cleaning/quarantine behaviour.
- **Quarantine instead of drop:** rejected rows keep their original values plus a
  `rejection_reason`, making data quality measurable and debuggable.
- **ANSI-safe parsing:** Spark 4.x enables ANSI mode by default, so string timestamps are
  parsed with `try_to_timestamp` (returns null on bad input) rather than throwing mid-job.
- **Avoid fan-out:** line items are rolled up to order grain before joining to orders;
  all revenue/ticket metrics are computed from that order-level table.
- **Calendar-aware rolling window:** the 7-day revenue window orders by `unix_date` and
  uses `rangeBetween(-6, 0)` so missing venue-days don't stretch the window.
- **Bounded global windows:** RFM `ntile` scoring runs after aggregation to customer grain
  (2,000 rows), so the required single-partition sort is cheap and predictable.

## Next steps

- Add a Delta Lake / Databricks variant of the pipeline (see `docs/databricks-mapping.md`).
- Orchestrate the layers with Airflow or Databricks Workflows.
- Add Structured Streaming ingestion for live POS events.
- Add a lightweight dashboard on top of the gold marts.

## License

[MIT](LICENSE)
