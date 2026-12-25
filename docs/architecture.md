# Architecture & Design Notes

## Medallion flow

```text
fnb-pipeline generate
  └─ data/raw/{venues,menu_items,orders,order_items}.csv + _manifest.json
        │
        ▼  bronze.py  (explicit schemas + ingest metadata)
data/bronze/{venues,menu_items,orders,order_items}/  + _manifest.json
        │
        ▼  silver.py  (clean, normalize, dedupe, referential checks, quarantine)
data/silver/orders/order_year=YYYY/order_month=M/            (Parquet)
data/silver/order_items/order_year=YYYY/order_month=M/       (Parquet)
data/silver/{menu_items,venues}/                             (Parquet)
data/silver/_rejected/{orders,order_items}/                  (Parquet + rejection_reason)
data/silver/_manifest.json
        │
        ▼  gold.py  (joins, aggregations, window functions)
data/gold/daily_venue_revenue/      (venue × day)
data/gold/menu_engineering/         (venue × menu item)
data/gold/customer_rfm/             (loyalty customer)
data/gold/hourly_demand/            (venue × weekday × hour)
data/gold/_manifest.json
```

Parquet is the default table format so the pipeline runs with only `pyspark` installed.
With `--format delta` (or `FNB_STORAGE_FORMAT=delta`) the same layer code writes and reads
**Delta Lake** tables at the same paths instead — see [Storage formats](#storage-formats-parquet-and-delta-lake).

## Storage formats: Parquet and Delta Lake

`PipelineConfig.storage_format` is `parquet` (default) or `delta`; it can be set via
`--format {parquet,delta}` on every CLI command or the `FNB_STORAGE_FORMAT` environment
variable. Layers never call `.parquet()` directly; they use `storage.py`:

| Helper | Parquet mode | Delta mode |
|---|---|---|
| `read_table` | `spark.read.parquet` | `spark.read.format("delta").load` (checks `_delta_log`) |
| `write_table` | overwrite Parquet | overwrite Delta with `overwriteSchema=true` |
| `merge_into_table` | overwrite Parquet | `MERGE INTO` when the Delta table exists, otherwise create it |

Which write path each table uses in Delta mode:

| Layer table | Write behaviour | Keys / partitioning |
|---|---|---|
| `bronze/*` | overwrite | — |
| `silver/orders` | **MERGE** (update / insert / source-delete) | key `order_id`, partitioned by `order_year`, `order_month` |
| `silver/order_items` | **MERGE** (update / insert / source-delete) | key `(order_id, line_id)`, partitioned by `order_year`, `order_month` |
| `silver/menu_items`, `silver/venues` | **MERGE** (update / insert / source-delete) | key `item_id` / `venue_id` |
| `silver/_rejected/*` | overwrite | — |
| `gold/*` | overwrite | — |

The silver MERGE uses `whenMatchedUpdateAll`, `whenNotMatchedInsertAll` and
`whenNotMatchedBySourceDelete`, so a full pipeline re-run is an exact, idempotent,
single-version refresh per table: changed rows are updated, new rows are inserted, rows
removed from the source are deleted. Every run writes one Delta commit per table, and Delta
retains old Parquet files referenced by the transaction log.

`delta_lake.py` exposes the Delta-specific tooling:

- `resolve_table_path(config, "gold.menu_engineering")` maps `layer.table` (dots become path
  segments, e.g. `silver._rejected.orders`) under the lake root, rejecting path escapes.
- `delta_history(spark, path, limit=...)` returns versions with operation, parameters and
  timestamp (CLI: `fnb-pipeline history <layer.table> --format delta`).
- `read_delta_version(spark, path, version)` reads a snapshot via `versionAsOf`
  (CLI: `fnb-pipeline show <layer.table> --version N --format delta`).

Local Delta requires the optional `delta` extra (`delta-spark`, Delta 4.5 on Spark 4.3);
`build_spark(enable_delta=True)` configures `DeltaSparkSessionExtension` /
`DeltaCatalog` and resolves the Delta Maven artifacts via `configure_spark_with_delta_pip`.
Use a separate `--data-dir` (e.g. `data-delta`) for Delta runs so Parquet and Delta files
are never mixed in one table directory.

## Synthetic data model

The generator (`src/fnb_pipeline/generate.py`) simulates a three-venue group:

| Venue | City | Seats | Category lean |
|---|---|---:|---|
| V01 Harbour Bar | Dublin | 80 | Beer, cocktails, spirits |
| V02 Anatolia Kitchen | Ankara | 120 | Mains, starters, desserts |
| V03 Rooftop 33 | Istanbul | 60 | Cocktails, wine, shareables |

Each of the 32 menu items has a list price, standard cost, prep time and a base popularity
weight. The weights deliberately encode menu-engineering archetypes (e.g. high-popularity,
low-margin Draft Lager; high-margin, low-popularity Truffle Honey Sour). Venue category
multipliers and small deterministic jitter make each venue's mix different.

Orders span 90 days from `2026-09-01`, with weekday seasonality (Friday/Saturday busier) and
a gradual +25% growth trend. Channels: Dine-in 78%, Takeaway 13%, Delivery 9%. Loyalty
customers appear on ~35% of orders from a pool of 2,000 IDs. Weekday happy hour (17:00–19:00)
applies a 20% discount to beverage lines.

### Injected quality issues (default 50k-order run)

| Issue | Mechanism | Example rows |
|---|---|---:|
| Duplicate order rows | exact copies appended | 250 |
| Duplicate line rows | exact copies appended | 1,287 |
| Malformed orders | bad timestamp / unknown venue / unknown channel | 60 |
| Voided / refunded lines | `VOID`, or `REFUND` with negative quantity | 771 |
| Malformed lines | unknown item, zero qty, blank order ID, bad discount | 256 |
| Messy but recoverable values | upper/whitespace variants of channel and status | ~1% each |

## Layer contracts

### Bronze

- One Parquet dataset per source file with the same column names and types as the raw CSV
  schema (`schemas.py`).
- Added metadata: `_ingest_date` (date), `_ingested_at` (timestamp), `_source_file`.
- `order_timestamp`, `opened_date` stay strings in bronze; parsing happens in silver.
- Missing raw CSV fails fast with a message pointing to `fnb-pipeline generate`.
- `bronze/_manifest.json` stores run date and row counts.

### Silver

**Dimensions**

- `venues`: trimmed IDs/names, `initcap` city, `opened_date` parsed with `try_to_date`,
  deduped by `venue_id`.
- `menu_items`: trimmed names, normalized category, typed prices/cost/prep minutes; valid =
  active + positive list price + non-negative cost; invalid/ inactive items quarantined.

**Orders** (`silver.py: clean_orders`)

| Check | Rejection reason |
|---|---|
| `order_id` null/blank | `missing_order_id` |
| timestamp cannot be parsed (`yyyy-MM-dd'T'HH:mm:ss`) | `invalid_timestamp` |
| normalized channel not in Dine-in / Takeaway / Delivery | `invalid_channel` |
| `venue_id` not in cleaned venues | `unknown_venue` |
| `table_size` null or ≤ 0 | `invalid_table_size` |

- Channel is lowercased/trimmed then mapped to canonical labels; payment method is mapped
  and defaults to `Unknown`.
- Blank `customer_id` becomes null (guest order).
- Duplicate `order_id` rows are deduplicated.
- Derived columns: `order_ts`, `order_date`, `order_year`, `order_month`, `order_hour`,
  `day_of_week`, `day_of_week_num` (ISO Monday=1 … Sunday=7).

**Order items** (`silver.py: clean_order_items`)

| Check | Rejection reason |
|---|---|
| `order_id` null/blank | `missing_order_id` |
| `line_id` null or ≤ 0 | `invalid_line_id` |
| `item_id` null/blank | `missing_item_id` |
| order not in valid silver orders | `order_not_valid` |
| item not in valid menu items | `unknown_item` |
| status (trimmed/uppercased) ≠ `COMPLETED` | `non_completed_status` |
| quantity null or ≤ 0 | `invalid_quantity` |
| unit price null or < 0 | `invalid_price` |
| discount null or outside [0, 1] | `invalid_discount` |

- Multiple reasons are joined with commas (e.g. `non_completed_status,invalid_quantity`).
- Valid rows are deduplicated on `(order_id, line_id)` and enriched with the parent order's
  `venue_id`, `order_date`, `order_year`, `order_month`.
- Output is partitioned by `order_year`, `order_month`.

### Gold marts

All monetary line calculations live in `enrich_items`:

- `gross_revenue = quantity × unit_price`
- `net_revenue = quantity × unit_price × (1 − discount_pct)`
- `discount_amount = gross_revenue − net_revenue`
- `cost_amount = quantity × standard_cost`
- `gross_profit = net_revenue − cost_amount`

`build_order_enriched` aggregates line items to order grain (`items_sold`, gross,
discount, net, profit) and `attach_order_dimensions` joins that onto silver orders. Every
order-grain mart (daily revenue, RFM, hourly demand) uses this table, preventing fan-out.

#### `daily_venue_revenue`

Grain: `venue_id × order_date`. Metrics: `orders_count`, `covers`, `items_sold`,
`gross_revenue`, `discount_amount`, `net_revenue`, `gross_profit`, `avg_ticket`.

Window (partitioned by `venue_id`, ordered by `unix_date(order_date)`):

- `prev_day_revenue = lag(net_revenue)`
- `dod_growth_pct = (net_revenue − prev_day_revenue) / prev_day_revenue × 100`
- `revenue_7d_rolling = sum(net_revenue) over rangeBetween(-6, 0)` → true 7 calendar days,
  even if a venue had no orders on some day.

#### `menu_engineering`

Grain: `venue_id × item_id`. Per item: `units_sold`, `popularity_pct` (share of venue
units), `net_revenue`, `gross_profit`, `avg_net_price`, `unit_profit`
(average net price − standard cost), `margin_pct`.

Thresholds: `percentile_approx(..., 0.5)` per venue for `popularity_pct` and `unit_profit`.
Strictly greater than the median = high.

| | High unit profit | Low unit profit |
|---|---|---|
| **High popularity** | Star | Plowhorse |
| **Low popularity** | Puzzle | Dog |

`revenue_rank_in_venue` uses `row_number()` ordered by net revenue descending.

#### `customer_rfm`

Grain: `customer_id` (non-guest orders only). Reference date = latest `order_date` in the
data. Metrics: `last_order_date`, `recency_days`, `frequency` (distinct orders),
`monetary` (net revenue), `avg_ticket`, `venues_visited`.

Scores use `ntile(5)` on customer-grain aggregates:

- `r_score`: most recent → 5
- `f_score`: highest frequency → 5
- `m_score`: highest monetary → 5

Segment rules (first match wins):

1. `r ≥ 4 and f ≥ 4 and m ≥ 4` → **Champions**
2. `r ≥ 3 and f ≥ 3` → **Loyal**
3. `r ≤ 2 and f ≥ 3` → **At Risk**
4. `r ≤ 2 and f ≤ 2` → **Lost**
5. `r ≥ 4` → **Promising**
6. otherwise → **Needs Attention**

Spark logs a "No Partition Defined for Window operation" warning here; the window is
intentionally global because scores are relative to the whole customer base. It runs on
the aggregated customer table (~2k rows), not on raw orders.

#### `hourly_demand`

Grain: `venue_id × day_of_week_num × order_hour`. Metrics: `orders_count`,
`avg_table_size`, `avg_ticket`, `net_revenue`.

- `venue_revenue_share_pct = net_revenue / sum(net_revenue) over venue × 100`
- `peak_slot_rank = row_number()` by net revenue descending per venue

## Spark / ANSI notes

- Spark 4.x enables ANSI mode by default. `to_timestamp` throws on malformed strings
  (`CANNOT_PARSE_TIMESTAMP`), so silver uses `try_to_timestamp` / `try_to_date` to map bad
  values to null and quarantine them with reasons.
- All CSV reads use explicit schemas rather than `inferSchema`, keeping bronze stable when
  malformed values appear.
- `SPARK_LOCAL_IP=127.0.0.1` avoids hostname resolution warnings on laptops;
  `build_spark` sets it by default.
- Local sessions use `spark.sql.session.timeZone=UTC`, UI disabled and configurable shuffle
  partitions (`SPARK_SHUFFLE_PARTITIONS`, default 8).
- RFM/date windows happen after aggregation or on daily grain, keeping shuffle volume small.

## Testing strategy

| Test file | Focus |
|---|---|
| `test_generate.py` | determinism, manifest counts, presence of every injected issue |
| `test_bronze.py` | typed Parquet output, metadata columns, missing raw error |
| `test_silver.py` | normalization, dedupe, each rejection reason, partitioned build |
| `test_gold.py` | discount/profit math, window math, 4 menu quadrants, hourly shares, RFM |
| `test_pipeline.py` | CLI generate + full `run-all` invariants on a generated sample |
| `test_delta.py` | format config + env, table-name resolution/guards, Delta MERGE update/insert/delete + idempotent re-merge, history + time travel, full `run-all --format delta` rerun with MERGE versions, Delta CLI flags/guards |

The Spark fixture is session-scoped (`local[2]`, 2 shuffle partitions) and built through
`build_spark`, enabling Delta extensions when `delta-spark` is installed. Delta tests are
skipped automatically without the optional `delta` extra, so the Parquet suite still runs
in seconds on a laptop.
