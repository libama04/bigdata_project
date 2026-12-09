# Evidence

Each screenshot must show the Onyxia ID / namespace **and** the date and time. Every script
prints a banner line `=== step | namespace/user=... | host=... | <UTC time> | root=s3://... ===`:
keep it visible, together with the browser/OS clock when possible.

| File | Content |
|---|---|
| `01_s3_raw.png` | S3 bucket: `bigdata_project/raw/` (CSV + `_ingest_metadata.json`) |
| `02_ingest_trace.png` | `01_ingest_raw.py`: snapshot metadata (size, SHA-256, download time) |
| `03_spark_clean_trace_1.png`, `_2.png` | `02_clean_spark.py` (Spark): trace line and data-quality table |
| `04_spark_analyze_trace_1.png` to `_5.png` | `03_analyze_spark.py` (Spark): gold datasets, worst routes, yearly table, delay causes |
| `06_duckdb_verify_trace_1.png`, `_2.png` | `04_verify_duckdb.py` (DuckDB): independent verification, ending with `VERIFICATION PASSED` |
| `07_benchmark_trace.png` | `05_benchmark.py`: pandas / DuckDB / Spark timings on Onyxia |
| `08_s3_processed_1.png`, `_2.png` | S3 bucket: `bigdata_project/processed/` (silver, gold, reports) |
| `09_k8s_job.png` | Kubernetes job `tgv-verify`: `kubectl get jobs,pods` and logs |

The Spark UI capture (`05_spark_ui.png`) is not provided: the UI only exists while the Spark session runs, and the traces document each Spark step.

## 01 - Raw data in S3

Contents of `bigdata_project/raw/`.

![01 - Raw data in S3](01_s3_raw.png)

## 02 - Ingestion

Output of `01_ingest_raw.py` (second run: existing snapshot, with the metadata of the initial download).

![02 - Ingestion](02_ingest_trace.png)

## 03 - Spark cleaning

Output of `02_clean_spark.py`, with the data-quality table.

![03 - Spark cleaning - screenshot 1/2](03_spark_clean_trace_1.png)

![03 - Spark cleaning - screenshot 2/2](03_spark_clean_trace_2.png)

## 04 - Spark analysis

Output of `03_analyze_spark.py`.

![04 - Spark analysis - screenshot 1/5](04_spark_analyze_trace_1.png)

![04 - Spark analysis - screenshot 2/5](04_spark_analyze_trace_2.png)

![04 - Spark analysis - screenshot 3/5](04_spark_analyze_trace_3.png)

![04 - Spark analysis - screenshot 4/5](04_spark_analyze_trace_4.png)

![04 - Spark analysis - screenshot 5/5](04_spark_analyze_trace_5.png)

## 06 - DuckDB verification

Output of `04_verify_duckdb.py`.

![06 - DuckDB verification - screenshot 1/2](06_duckdb_verify_trace_1.png)

![06 - DuckDB verification - screenshot 2/2](06_duckdb_verify_trace_2.png)

## 07 - Benchmark

Output of `05_benchmark.py`.

![07 - Benchmark](07_benchmark_trace.png)

## 08 - Processed data in S3

Contents of `bigdata_project/processed/`.

![08 - Processed data in S3 - screenshot 1/2](08_s3_processed_1.png)

![08 - Processed data in S3 - screenshot 2/2](08_s3_processed_2.png)

## 09 - Kubernetes job

Job `tgv-verify` (DuckDB verification in its own pod).

![09 - Kubernetes job](09_k8s_job.png)