# Running this pipeline on Databricks / Delta Lake

By default the project uses only PySpark + Parquet so anyone can run it without cloud
credentials or extra dependencies. An optional local **Delta Lake variant** (`--format
delta`) runs the same layers with Delta tables, MERGE and time travel, and the same layer
logic maps cleanly to a Databricks workspace if you want to demonstrate Databricks
experience in addition to local Spark.

## Concept mapping

| Local project | Databricks equivalent |
|---|---|
| `raw/*.csv` under `data/raw` | CSV files in a Unity Catalog volume (`/Volumes/<catalog>/<schema>/raw/...`) or cloud storage (`s3://` / `abfss://`) |
| `data/bronze/<table>` Parquet | `bronze.<table>` Delta tables |
| `data/silver/...` Parquet partitioned by year/month | `silver.orders`, `silver.order_items` Delta tables partitioned by `order_year`, `order_month` |
| `data/silver/_rejected/*` | `silver.rejected_orders`, `silver.rejected_order_items` Delta tables |
| `data/gold/*` Parquet | `gold.daily_venue_revenue`, `gold.menu_engineering`, `gold.customer_rfm`, `gold.hourly_demand` |
| `fnb-pipeline run-all` CLI | Databricks Workflow / Lakeflow Job with one task per layer |
| `fnb-pipeline run-all --format delta` (optional local Delta variant) | Delta tables in a Unity Catalog schema/catalog, e.g. `bronze.orders`, `silver.orders`, `gold.menu_engineering` |
| `spark.sql.shuffle.partitions=8` | Cluster defaults / `spark.conf` tuned by cluster size |
| pytest suite | Local pytest in CI + Databricks notebook or wheel task assertions |

## What changes in code

1. **SparkSession** — on Databricks the cluster provides `spark`; skip `build_spark()`.
2. **Paths / catalogs** — replace local `PipelineConfig` directories with Unity Catalog
   table names or volume paths, e.g.:
   ```python
   (bronze_df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable("bronze.orders"))
   ```
3. **Read tables** — swap `spark.read.parquet(path)` in `silver.py` / `gold.py` for
   `spark.table("bronze.orders")`, or use `pipeline`-friendly view names.
4. **Delta-specific improvements** — the local `--format delta` variant already covers
   Delta table writes, idempotent `MERGE` (update/insert/source-delete) on keyed silver
   tables, overwrite with `overwriteSchema`, version history and time travel. On Databricks
   you would add `OPTIMIZE` / `ZORDER BY (venue_id, order_date)` on gold marts, Liquid
   Clustering or `mergeSchema` where schemas evolve, and Unity Catalog governance/lineage.
5. **Orchestration** — create a Databricks Job with tasks:
   `generate/ingest` → `bronze` → `silver` → `gold` → `data quality checks`.
   Package `src/fnb_pipeline` as a wheel and attach it to the job cluster.
6. **Serverless/SQL checks** — add Databricks SQL dashboard queries on the gold tables
   (e.g. menu classification counts per venue, RFM distribution, peak slots).

## Local Delta Lake option (implemented)

The repository includes a local Delta Lake variant; no Databricks workspace is needed:

```bash
pip install -e ".[dev,delta]"                         # optional `delta` extra (delta-spark 4.5)
fnb-pipeline run-all --format delta --data-dir data-delta
fnb-pipeline history silver.orders --format delta --data-dir data-delta
fnb-pipeline show gold.menu_engineering --version 0 --format delta --data-dir data-delta --limit 5
```

- Every layer writes Delta tables (`_delta_log/`) instead of Parquet; silver `orders` /
  `order_items` stay partitioned by `order_year` / `order_month`.
- Keyed silver tables are refreshed with `MERGE INTO` (`whenMatchedUpdateAll`,
  `whenNotMatchedInsertAll`, `whenNotMatchedBySourceDelete`), so re-runs are idempotent and
  each layer run creates one new table version.
- `history` reads the Delta transaction log; `show --version N` uses `versionAsOf` for time
  travel. Bronze/gold/rejected tables are overwritten with `overwriteSchema`.
- `build_spark(enable_delta=True)` configures the Delta session:

```python
builder = (
    SparkSession.builder
    .master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
# configure_spark_with_delta_pip(builder) adds the Delta Maven package
```

On Databricks the same table paths/names become Unity Catalog tables and the CLI stages
become Workflow/Lakeflow tasks; add `OPTIMIZE`/`ZORDER` and catalog governance there.

## Suggested talking points for interviews

- Why medallion layers: raw fidelity in bronze, trusted and partitioned data + measurable
  rejects in silver, business-ready aggregates in gold.
- Why `try_to_timestamp` in Spark 4: ANSI mode turns bad timestamp strings into job
  failures; explicit parsing + quarantine makes data quality observable instead of losing
  the job.
- Why order-level financials are aggregated before joining: joining line items to orders
  and then summing totals fans out and double-counts revenue.
- Why `rangeBetween(-6, 0)` on `unix_date`: row-based windows break when a venue has no
  orders on a day; range-based windows stay calendar-correct.
- How menu engineering thresholds are derived from venue medians with
  `percentile_approx`, and how RFM uses `ntile(5)` after aggregation.
- How Delta `MERGE` (upsert + `whenNotMatchedBySourceDelete`) keeps full refreshes idempotent
  while the transaction log gives free versioning, history and time travel.
