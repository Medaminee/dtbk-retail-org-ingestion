# Retail Org Ingestion (Customers → Bronze/Silver)

Ingest and refine a customers dataset on Databricks using a **Bronze → Silver** Delta Lake pattern.

- **Bronze**: Auto Loader (CSV) → Delta table, adds metadata (`source_file_name`, `load_timestamp`).
- **Silver**: Upserts cleaned, typed data from Bronze (via **Change Data Feed**) with bounded dedup and schema hygiene.

## Project layout

```
src/
  customers/
    __init__.py
    load_customers_silver.py
  retail_org_common/
    __init__.py
    load_bronze_csv_file.py
  utils/
    __init__.py
    models.py
    utils.py
tests/
  __init__.py
  test_load_bronze_csv_file.py
  test_load_customers_silver.py
```

## Prerequisites

- Python **3.9+**
- Apache Spark / Databricks (Auto Loader + Delta)
- Delta Lake / Databricks Runtime with **Change Data Feed (CDF)** enabled on the Bronze table
- (Local dev) `uv` for installing

## Core concepts

### Delta table identifiers

We pass a lightweight spec object to identify tables:

```python
# utils/models.py (example)
from dataclasses import dataclass

@dataclass
class DeltaTable:
    catalog: str
    schema: str
    table: str
    @property
    def fqn(self) -> str:
        return f"{self.catalog}.{self.schema}.{self.table}"
```

> Note: This is **not** `delta.tables.DeltaTable`; it’s a simple descriptor for `catalog.schema.table`.

### Logging

Both loaders accept an optional `logger` (default is created by `utils.utils.create_file_logger`).

## Usage

### Bronze loader (CSV → Bronze Delta)

```python
from retail_org_common.load_bronze_csv_file import LoadBronzeCSVFile
from utils.models import DeltaTable

bronze = LoadBronzeCSVFile(
    spark=spark,
    folder_path="/mnt/raw/customers",           # Auto Loader source folder
    target=DeltaTable("main", "bronze", "customers"),
    delimiter=",",                               # CSV delimiter
)

# 1) Streaming read with metadata
df = bronze.load_staging_files(schema_path="/mnt/schemas/raw")

# 2) Write to Delta with availableNow
bronze.write_to_bronze_table(df, checkpoint_root="/mnt/checkpoints/bronze")
```

**What it does**
- Uses `cloudFiles` (Auto Loader) to read CSVs.
- Adds:
    - `source_file_name = _metadata.file_name`
    - `load_timestamp = current_timestamp()`
- Writes to `main.bronze.customers` via `DataStreamWriter.table(...)` with `availableNow=True`.

### Silver loader (Bronze CDF → Silver upsert)

```python
from customers.load_customers_silver import LoadCustomersSilver
from utils.models import DeltaTable

silver = LoadCustomersSilver(
    spark=spark,
    target=DeltaTable("main", "silver", "customers"),
    source=DeltaTable("main", "bronze", "customers"),
    epoch_in_millis=False,  # set True if input epochs are in ms
)

silver.process_stream(checkpoint_path="/mnt/checkpoints/silver")
```

**What it does**
- Reads **Change Data Feed** from `main.bronze.customers`: `spark.readStream.option("readChangeFeed","true").table(...)`.
- Cleans & types fields, converts epoch → timestamp, trims/collapses whitespace, `NULL`s empty strings.
- Bounded dedup on `(customer_id, valid_from)`.
- Upsert (MERGE) into `main.silver.customers` matching on `(customer_id, valid_from)`.
- Runs with `availableNow=True` via `foreachBatch`.

## Field handling (Silver)

- Numeric casts: `customer_id -> Long`, `tax_id -> Double -> Long`, `lon/lat -> Double`, `loyalty_segment -> Double -> Integer`
- Strings: trimmed, inner whitespace collapsed (`\s+ -> ' '`), empty → `NULL`
- Epochs: `valid_from`, `valid_to` to timestamp
    - `epoch_in_millis=False`: seconds
    - `epoch_in_millis=True`: milliseconds (divides by 1000.0 before casting)

## Enabling CDF (Bronze)

Create/alter your Bronze table with CDF:

```sql
ALTER TABLE main.bronze.customers SET TBLPROPERTIES (delta.enableChangeDataFeed = true);
```

## Checkpoints & schema locations

- **Bronze**:
    - Schema tracking (Auto Loader): `schema_path/<table-name>`
    - Checkpoint: `checkpoint_root/<table-name>`
- **Silver**:
    - Checkpoint: `checkpoint_path/<catalog_schema_table>` (dots replaced with `_` by the code)

## Running tests

Unit tests are **pure-mock** (no Spark cluster required).

```bash
pytest -q
# or:
uv run pytest -q
```

What tests cover:
- Reader/writer chain building
- Logging on success/error
- Argument plumbing (options, query names, checkpoints)
- Upsert logic path (skips on empty, merge on non-empty)
- Stubbing of `pyspark.sql.functions` to avoid SparkContext in unit tests

> Tip: If you see `AssertionError: SparkContext._active_spark_context is not None`, you’re calling real `F.*` without Spark. The tests patch `F` **inside the module under test** to avoid this.

## Example end-to-end (Databricks Notebook)

```python
from utils.models import DeltaTable
from retail_org_common.load_bronze_csv_file import LoadBronzeCSVFile
from customers.load_customers_silver import LoadCustomersSilver

bronze_tbl = DeltaTable("main", "bronze", "customers")
silver_tbl = DeltaTable("main", "silver", "customers")

# Bronze
bronze_loader = LoadBronzeCSVFile(
    spark, folder_path="dbfs:/mnt/raw/customers", target=bronze_tbl
)
bronze_df = bronze_loader.load_staging_files(schema_path="dbfs:/mnt/schemas/raw")
bronze_loader.write_to_bronze_table(bronze_df, checkpoint_root="dbfs:/mnt/chk/bronze")

# Silver
silver_loader = LoadCustomersSilver(
    spark, target=silver_tbl, source=bronze_tbl, epoch_in_millis=False
)
silver_loader.process_stream(checkpoint_path="dbfs:/mnt/chk/silver")
```

## Code style & quality (optional)

- Lint: `uv run ruff check`
- Format: `uv run ruff format`

## License

MIT
