# TGV punctuality pipeline (2018-2026)

**Authors:** LIBAMA David · CATTIN-QUEST Julian

## Prerequisites

- An Onyxia account with a personal S3 bucket (on Onyxia the bucket has the same name as the namespace).
- A *VSCode-PySpark* or *Jupyter-PySpark* service (Spark, Java and the `AWS_*` S3 variables are preset), Python >= 3.10.
- `pip install -r src/requirements.txt` (DuckDB, pandas, pyarrow, s3fs; PySpark is provided by the service, do not reinstall it).
- `kubectl` (already in the service) for the optional Kubernetes job.

## Dataset

- **Name:** Régularité mensuelle TGV par liaisons (SNCF Voyageurs / AQST)
- **URL:** <https://ressources.data.sncf.com/explore/dataset/regularite-mensuelle-tgv-aqst/>
- **License:** Open Database License (ODbL)
- **Download date:** 2026-12-08 14:44 UTC (also stored in `raw/_ingest_metadata.json`)
- **Size:** 2,909,048 bytes (2.9 MB), one CSV, 12,907 rows x 26 columns (SHA-256 in `raw/_ingest_metadata.json`)

## Problem statement

Which TGV routes had the highest share of late arrivals between 2018 and 2026? How do punctuality and the causes of delay evolve year by year? Rates are recomputed from train counts and checked by a second, independent engine (DuckDB).

## S3 paths

Bucket: `$S3_BUCKET`, prefix `bigdata_project/`.

| Data | Path |
|---|---|
| Raw | `s3://$S3_BUCKET/bigdata_project/raw/` (CSV + `_ingest_metadata.json`) |
| Clean (Parquet by year) | `s3://$S3_BUCKET/bigdata_project/processed/silver/tgv_clean/` |
| Final datasets | `s3://$S3_BUCKET/bigdata_project/processed/gold/{route_punctuality,yearly_punctuality,delay_causes_by_year}/` |
| Reports | `s3://$S3_BUCKET/bigdata_project/processed/{quality_report,verification,benchmark}/` |

## Reproduction

```bash
git clone https://github.com/libama04/bigdata_project.git && cd bigdata_project
pip install -r src/requirements.txt
export S3_BUCKET="$KUBERNETES_NAMESPACE"   # your Onyxia bucket
./src/run_all.sh                           # steps 1 to 5
```

| Step | Script | Tool | Output |
|---|---|---|---|
| 1 | `01_ingest_raw.py` | Python + s3fs | raw CSV on S3 (1-5 MB check, SHA-256) |
| 2 | `02_clean_spark.py` | Spark | clean Parquet + data-quality report |
| 3 | `03_analyze_spark.py` | Spark | 3 final datasets |
| 4 | `04_verify_duckdb.py` | DuckDB (`src/sql/`) | recomputes rates from the raw CSV, fails on mismatch |
| 5 | `05_benchmark.py` | pandas / DuckDB / Spark | timings of the alternatives |

- **Restart after a failure:** each step overwrites its own output; re-run `./src/run_all.sh`, or resume with `./src/run_all.sh 3` (from step 3). Step 1 keeps an existing snapshot; `python src/01_ingest_raw.py --force` refreshes it (the source is updated monthly, so figures change).
- **Expired S3 token:** restart the service (or renew the `AWS_*` variables) and re-run.
- **Kubernetes job (step 4 in its own pod):** commands at the top of `k8s/verify-job.yaml`.
- **Local run without S3:** `export DATA_ROOT=/tmp/tgv` instead of `S3_BUCKET`.
- **Evidence:** numbered screenshots in `evidence/` (list in `evidence/README.md`).