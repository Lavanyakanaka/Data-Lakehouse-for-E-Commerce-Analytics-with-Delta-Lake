# Data Lakehouse for E-Commerce Analytics with Delta Lake

This project builds a full **data lakehouse pipeline** using:
- **Apache Spark (master/worker cluster)**
- **Delta Lake** for ACID tables and transaction logs
- **MinIO** as S3-compatible object storage
- **Docker Compose** for reproducible execution

It implements all required capabilities:
- ACID Delta ingestion
- Schema enforcement
- Partitioning
- MERGE upsert
- Time travel query
- OPTIMIZE ZORDER
- VACUUM (retain 0 hours)
- Structured streaming ingestion
- Data quality constraint (`price > 0`)

---

## Architecture

```text
+-------------------+          +-------------------+
|   Spark Worker    |          |   Spark Worker    |
+---------^---------+          +---------^---------+
          |                              |
          +--------------+---------------+
                         |
                  +------v-------+
                  | Spark Master |
                  +------^-------+
                         |
                 spark-submit from app
                         |
                  +------v------+
                  |   App ETL   |
                  +------^------+
                         |
                 S3A endpoint (MinIO)
                         |
                  +------v------+
                  |    MinIO    |
                  | bucket=data |
                  +-------------+
```

---

## Project Structure

```text
.
├── docker-compose.yml
├── Dockerfile
├── .env.example
├── requirements.txt
├── README.md
├── src/
│   └── pipeline.py
└── data/
    ├── products.csv
    ├── customers.csv
    ├── updates.csv
    └── sales.csv
```

---

## Environment Variables

Create a local `.env` file (or use defaults):

```env
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin
MINIO_ENDPOINT=http://minio:9000
SPARK_MASTER_URL=spark://spark-master:7077
SPARK_UI_PORT=8080
SPARK_MASTER_PORT=7077
MINIO_API_PORT=9000
MINIO_CONSOLE_PORT=9001
```

---

## Run

From repository root:

```bash
docker-compose up --build
```

Expected behavior:
- `spark-master`, `spark-worker`, and `minio` containers start
- `app` container runs `src/pipeline.py`
- pipeline completes and `app` exits with code `0`

UIs:
- Spark UI: http://localhost:8080
- MinIO Console: http://localhost:9001

---

## What `pipeline.py` Does

1. Creates MinIO bucket `data` if missing.
2. Uploads seed files to `s3://data/raw/`.
3. Reads `products.csv` with enforced schema and writes Delta table:
   - Path: `s3a://data/warehouse/products`
   - Partitioned by `category`
4. Adds Delta constraint:
   - `price_positive` = `price > 0`
5. Attempts invalid insert (`price = -10`) and confirms constraint violation.
6. Loads `customers.csv` into `s3a://data/warehouse/customers`.
7. MERGEs `updates.csv` on `customer_id`:
   - matched => update `email`, `last_updated_date`, `first_name`, `last_name`
   - not matched => insert all
8. Executes time travel query (`VERSION AS OF 0` equivalent captured version) for `customer_id=5`.
9. Runs `OPTIMIZE ... ZORDER BY (product_id)` on products.
10. Runs `VACUUM ... RETAIN 0 HOURS` on customers with retention safety disabled.
11. Simulates structured streaming from `sales.csv` into Delta table:
    - Path: `s3a://data/warehouse/sales`
    - Output mode: `append`
    - Trigger: `availableNow=True` (finite execution)

---

## Verification Checklist (Mapped to 12 Core Requirements)

### 1) docker-compose with Spark + MinIO + app
- File exists: `docker-compose.yml`
- Services present: `spark-master`, `spark-worker`, `minio`, `app`
- App auto-runs full ETL via `spark-submit`

### 2) `.env.example`
- File exists and includes required keys (`MINIO_ACCESS_KEY`, `MINIO_SECRET_KEY`, `SPARK_MASTER_URL`, etc.)

### 3) Bucket creation
- Pipeline creates bucket `data` if not present
- Verify in MinIO UI or with MinIO client

### 4) Batch ingestion `products.csv` -> Delta
- Destination: `s3a://data/warehouse/products`
- `_delta_log` exists under products path
- Count equals records in `data/products.csv`

### 5) Enforced products schema
Required schema in code:
- `product_id` integer
- `product_name` string
- `category` string
- `price` double
- `stock_quantity` integer

### 6) Partitioning by category
- Write operation uses `.partitionBy("category")`
- Verify with `DESCRIBE DETAIL` and `partitionColumns`

### 7) MERGE upsert for customers
- Target: `s3a://data/warehouse/customers`
- Source: `data/updates.csv`
- Match: `customer_id`
- Updated customer example: `customer_id=5`
- New customer example: `customer_id=1001`

### 8) Time travel on customers
- Query latest and previous table version for `customer_id=5`
- Confirms old email vs new email

### 9) OPTIMIZE ZORDER on products
- SQL executed: `OPTIMIZE delta.`...` ZORDER BY (product_id)`
- Verify in `_delta_log` operation metadata

### 10) VACUUM on customers
- Sets `spark.databricks.delta.retentionDurationCheck.enabled=false`
- SQL executed: `VACUUM ... RETAIN 0 HOURS`
- Verify VACUUM transaction in `_delta_log`

### 11) Streaming ingestion sales
- Structured stream reads CSV directory with schema
- Writes Delta append to `s3a://data/warehouse/sales`
- Finite run (`availableNow`) and exits cleanly

### 12) Data quality constraint `price > 0`
- Added via `ALTER TABLE ... ADD CONSTRAINT price_positive CHECK (price > 0)`
- Invalid insert with negative price intentionally fails

---

## Optional Manual Validation Commands (inside app container)

```bash
# Example: open shell in app container
docker exec -it lakehouse-app bash

# Launch pyspark with Delta packages if needed for ad-hoc checks
```

Or use the logs from `docker-compose up --build` where the script prints:
- row counts
- partition detail
- updated/new customer checks
- time travel emails
- streaming completion

---

## Notes

- This setup is intentionally reproducible and evaluation-friendly.
- The pipeline is idempotent for repeated runs (`overwrite` for base tables + deterministic merge logic).
- For production scale, consider:
  - schedule-based OPTIMIZE/VACUUM
  - CDC ingestion pattern
  - bronze/silver/gold table layering
  - stricter schema evolution strategy
