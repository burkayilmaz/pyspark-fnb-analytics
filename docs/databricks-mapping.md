# Running this pipeline on Databricks / Delta Lake

The local project deliberately uses only PySpark + Parquet so anyone can run it without
cloud credentials. The same layer logic maps cleanly to a Databricks workspace if you want
to demonstrate Databricks experience in addition to local Spark.

## Concept mapping

| Local project | Databricks equivalent |
|---|---|
| `raw/*.csv` under `data/raw` | CSV files in a Unity Catalog volume (`/Volumes/<catalog>/<schema>/raw/...`) or cloud storage (`s3://` / `abfss://`) |
| `data/bronze/<table>` Parquet | `bronze.<table>` Delta tables |
| `data/silver/...` Parquet partitioned by year/month | `silver.orders`, `silver.order_items` Delta tables partitioned by `order_year`, `order_month` |
| `data/silver/_rejected/*` | `silver.rejected_orders`, `silver.rejected_order_items` Delta tables |
| `data/gold/*` Parquet | `gold.daily_venue_revenue`, `gold.menu_engineering`, `gold.customer_rfm`, `gold.hourly_demand` |
| `fnb-pipeline run-all` CLI | Databricks Workflow / Lakeflow Job with one task per layer |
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
4. **Delta-specific improvements** — enable `mergeSchema` or use `MERGE INTO` for
   idempotent re-runs; `OPTIMIZE` / `ZORDER BY (venue_id, order_date)` on gold marts;
   Delta time travel for auditing daily snapshots.
5. **Orchestration** — create a Databricks Job with tasks:
   `generate/ingest` → `bronze` → `silver` → `gold` → `data quality checks`.
   Package `src/fnb_pipeline` as a wheel and attach it to the job cluster.
6. **Serverless/SQL checks** — add Databricks SQL dashboard queries on the gold tables
   (e.g. menu classification counts per venue, RFM distribution, peak slots).

## Local Delta Lake option (future step)

If you want Delta Lake locally without Databricks, add `delta-spark` compatible with the
Spark version and configure:

```python
builder = (
    SparkSession.builder
    .master("local[*]")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
)
```

Then write with `.format("delta")` instead of `.parquet()`. This is listed as a next step
in the README rather than included in v1 to keep the default setup lightweight.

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
