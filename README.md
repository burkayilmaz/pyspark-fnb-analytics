# pyspark-fnb-analytics

PySpark lakehouse pipeline for a multi-venue food & beverage group: synthetic POS data
generation, bronze/silver/gold Parquet layers, menu engineering, customer RFM and
hourly demand analytics.

> 🚧 Project is under active development. Layers are being added incrementally.

## Problem

A bar/restaurant group with multiple venues wants to answer questions such as:

- Which menu items are **Stars**, **Plowhorses**, **Puzzles** or **Dogs** per venue?
- Which customers are **Champions**, **At Risk** or **Lost** (RFM)?
- When are the peak demand slots per venue and weekday?
- How is daily net revenue trending (day-over-day growth, 7-day rolling revenue)?

This project builds a local, reproducible Spark lakehouse for those questions using
deterministic synthetic POS data — no cloud credentials or paid services required.

## Planned stack

| Layer | Tool |
|---|---|
| Data generation | Python (seeded, deterministic synthetic POS data) |
| Processing | PySpark 4.x (local mode) |
| Storage | Parquet medallion layers (`raw` CSV → `bronze` → `silver` → `gold`) |
| Analytics | Menu engineering, RFM segmentation, hourly demand, rolling revenue marts |
| Testing | pytest (unit + Spark integration), Ruff, GitHub Actions |

## Planned architecture

```
data/raw/*.csv ──▶ bronze (typed Parquet + ingest metadata)
                      │
                      ▼
             silver (cleaned, deduplicated,
             referential checks + rejected rows, partitioned by year/month)
                      │
                      ▼
             gold marts: daily_venue_revenue,
             menu_engineering, customer_rfm, hourly_demand
```

## Roadmap

- [ ] Project scaffold, tooling and docs
- [ ] Deterministic synthetic F&B POS data generator
- [ ] Bronze ingestion with explicit schemas
- [ ] Silver cleaning, deduplication and quarantine
- [ ] Gold marts with Spark window functions (menu engineering, RFM, demand)
- [ ] CLI runner + end-to-end Spark integration tests
- [ ] GitHub Actions CI
- [ ] Architecture notes, Databricks mapping and sample results

## License

[MIT](LICENSE)
