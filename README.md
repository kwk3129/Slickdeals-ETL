# Slickdeals ETL

Hourly pipeline that crawls [Slickdeals](https://slickdeals.net/), lands raw JSON in S3, builds a deal fact table and two dimensions with Spark on EMR Serverless, and loads the current partition into Redshift for analysis.

Scrapy collects each deal card and its detail page. Spark maintains `dim_deal_finder` and a slowly changing `dim_store`, then writes `deal_f` as Parquet partitioned by the Airflow logical date and hour. Redshift replaces the dimension tables with that snapshot and merges the fact rows so a rerun of the same hour does not duplicate them.

## Architecture

```mermaid
flowchart LR
  spider[Scrapy spider]
  raw["S3 raw/date=/hour=/deals.json"]
  emr[EMR Serverless Spark]
  dims["S3 dim_deal_finder and dim_store Parquet"]
  fact["S3 deal_f Parquet"]
  rs[Redshift]
  checks[SQL checks]

  spider --> raw
  raw --> emr
  emr --> dims
  emr --> fact
  dims --> rs
  fact --> rs
  rs --> checks
```

One Airflow DAG, `slickdeals_pipeline`, runs the chain. It is hourly (`0 * * * *`) with catchup off. The logical date (`data_interval_start`) is the partition: `date=YYYY-MM-DD/hour=H`. The previous hour is the prior dimension snapshot and the prior raw file. Spark overwrites only the current partition.

## Tech stack

- Scrapy for the crawl
- Apache Airflow for orchestration. Local image is Airflow 3.0.6. The CDK stack targets MWAA 3.0.6
- Amazon EMR Serverless (Spark, release `emr-6.7.0` unless `EMR_RELEASE_LABEL` is set)
- Amazon S3 for raw JSON and warehouse Parquet
- Amazon Redshift for the warehouse tables
- AWS CDK for the MWAA VPC, environment, and S3 uploads

## Data model

`dim_deal_finder` is the poster dimension. A new `deal_finder` value gets a new `deal_finder_key`. A name that already exists keeps its key.

`dim_store` is SCD Type 2 on the store address.

- A new store is inserted with `start_date` equal to the crawl date (`YYYYMMDD` on the deal) and `end_date` `99991231`.
- If the same store comes in with a different address, the open row is closed by setting `end_date` to the crawl date minus one day, and a new row is inserted with a new `store_key`, the new address, `start_date` of the crawl date, and `end_date` `99991231`.
- Stores whose address did not change are carried forward.
- Each S3 partition is a full snapshot of the dimension after that hour, not a delta file.

`deal_f` is the fact, one row per title in the hour compared with the previous hour.

- Titles that were not in the previous file are new reads: `is_initial_read` is true and the counts are the values from this crawl.
- Titles that were already present are updates: `is_initial_read` is false, and `comment_count`, `views`, and `vote_count` are the difference from the previous file.
- `store_key` is the store row whose `start_date`/`end_date` range contains the deal date.
- `date_key` is the deal date (`YYYYMMDD`), not the partition hour.

The warehouse DDL matches `redshift/redshift.sql`. The runnable `CREATE TABLE IF NOT EXISTS` statements, including the load staging tables, live in the DAG.

| Table | Grain | Notes |
| --- | --- | --- |
| `public.dim_deal_finder` | one row per poster | surrogate `deal_finder_key` |
| `public.dim_store` | one row per store address version | SCD2, open row `end_date = 99991231` |
| `public.deal_f` | one new or updated deal observation | `is_initial_read` marks the first sighting |
| `public.deal_f_stage` | current hour only | replaced on every load |
| `public.etl_deal_f_batch` | rows already merged for a partition | used to delete that hour on rerun |

## Repository layout

```
slickdeals/                 Scrapy project (the only copy)
spark-etl/jobs/             dim_job.py and fact_job.py
Class_Airflow/dags/         slickdeals_pipeline.py and slickdeals_config.py
Class_Airflow/              local Docker Compose and airflow.cfg
airflow-cdk/                MWAA CDK app
redshift/redshift.sql       DDL, sample COPY, and analytic queries
slickdeals_data/            historical crawl files, not read by the DAG
tests/test_config.py        partition path tests
```

The CDK app uploads `Class_Airflow/dags`, `slickdeals/`, `spark-etl/jobs`, and `airflow-cdk/requires` into the pipeline bucket. There is no second Scrapy tree.

## Configuration

Settings are read from environment variables. If a variable is unset, Airflow Variable of the same name is used. Defaults are generic names, not an account.

| Name | Default | Purpose |
| --- | --- | --- |
| `S3_BUCKET` | `slickdeals-etl-bucket` | Raw JSON, warehouse Parquet, Spark scripts, Scrapy project |
| `AWS_REGION` | `us-west-2` | Region for CDK |
| `CDK_DEFAULT_ACCOUNT` | `xxxx` | Account passed to CDK. Set this before deploy |
| `EMR_EXECUTION_ROLE_ARN` | empty | EMR Serverless job execution role. Required to run |
| `REDSHIFT_IAM_ROLE_ARN` | empty | Role on the Redshift cluster used by COPY. Required to run |
| `AWS_CONN_ID` | `aws_conn` | Airflow AWS connection |
| `REDSHIFT_CONN_ID` | `redshift_default` | Airflow Redshift connection |
| `MWAA_ENV` | `slickdeals-mwaa` | MWAA environment name |
| `SCRAPY_PROJECT_DIR` | `/opt/airflow` | Local Scrapy project. MWAA downloads `s3://$S3_BUCKET/slickdeals/` when this path has no `scrapy.cfg` |
| `SPARK_JOBS_DIR` | image path or `spark-etl/jobs` | Uploaded to `s3://$S3_BUCKET/spark_etl/` when the directory exists |
| `RAW_PREFIX` | `raw` | Raw JSON prefix |
| `WAREHOUSE_PREFIX` | `data_warehouse` | Parquet prefix |
| `EMR_RELEASE_LABEL` | `emr-6.7.0` | EMR Serverless release |

Create Airflow connections before the first AWS run:

- `aws_conn`, connection type Amazon Web Services, with credentials that can read and write the bucket and call EMR Serverless.
- `redshift_default`, connection type Amazon Redshift, with host, database, user, password, and port. The cluster must be able to assume `REDSHIFT_IAM_ROLE_ARN`.

The DAG fails in `prepare_run` if `S3_BUCKET`, `EMR_EXECUTION_ROLE_ARN`, or `REDSHIFT_IAM_ROLE_ARN` is empty. The default bucket name is only a placeholder. Use a bucket you own.

## Run locally with Docker

From the repository root:

```bash
export S3_BUCKET=your-bucket-name
export EMR_EXECUTION_ROLE_ARN=arn:aws:iam::account:role/emr-execution
export REDSHIFT_IAM_ROLE_ARN=arn:aws:iam::account:role/redshift-copy
export AWS_REGION=us-west-2
docker build -t airflow_class .
cd Class_Airflow
docker compose up airflow-init
docker compose up
```

The UI is at `http://localhost:8080` with user `airflow` and password `airflow`. Trigger `slickdeals_pipeline`. The image installs Scrapy and the Amazon provider. Spark jobs are copied to `/opt/airflow/spark-etl/jobs` and uploaded by the DAG.

The compose file passes the variables above into the Airflow containers. Point `aws_conn` at your account from the UI or `airflow connections add`.

## Run on AWS

1. Set `CDK_DEFAULT_ACCOUNT`, `CDK_DEFAULT_REGION`, `S3_BUCKET`, and `MWAA_ENV`.
2. From `airflow-cdk/`, install `aws-cdk-lib` and the CDK CLI, then `cdk deploy` the backend stack and the environment stack. `app.py` wires both. `cdk.context.json` caches availability zones for the placeholder account `xxxx` only. A real account needs AWS credentials so CDK can look up availability zones. `cdk synth --lookups false` skips that lookup.
3. The environment stack creates the bucket, uploads DAGs, the Scrapy project, Spark jobs, and `requires/requirements.txt` (`scrapy==2.11.2`), and starts MWAA.
4. On MWAA, set the same names as Airflow Variables or environment configuration: `S3_BUCKET`, `EMR_EXECUTION_ROLE_ARN`, `REDSHIFT_IAM_ROLE_ARN`, and the two connection ids if you do not use the defaults.
5. Attach `REDSHIFT_IAM_ROLE_ARN` to the Redshift cluster with read access to `raw/` and `data_warehouse/`.
6. The EMR execution role needs read/write on the bucket and read on the EMR Serverless logs prefix `airflow_logs/`.
7. Unpause `slickdeals_pipeline`.

CDK bucket uploads and the DAG upload task both write `spark_etl/dim_job.py` and `spark_etl/fact_job.py`. The DAG upload runs only when `SPARK_JOBS_DIR` exists on the worker, which it does in the local image and not on MWAA. MWAA uses the CDK upload.

## Data quality

Spark fails the EMR step before writing if:

- `dim_deal_finder.deal_finder_key` or `deal_finder` is not unique
- `dim_store.store_key` is not unique
- more than one open `dim_store` row exists for a store (`end_date = 99991231`)
- any `deal_f.title` is null or blank
- more than half of `deal_f.deal_price` values are null

After the Redshift load, `check_dimension_keys` and `check_fact_nulls` run the same rules in SQL and fail the task when the query returns 0.

## Idempotency

- Raw JSON for the hour is uploaded with replace.
- Dimension and fact Parquet paths are written with Spark `overwrite`, so only that `date=/hour=` directory is replaced. `_SUCCESS` markers are turned off so Redshift `COPY` of the directory stays Parquet-only.
- `dim_deal_finder` and `dim_store` are loaded with `S3ToRedshiftOperator` `method=REPLACE`, which truncates the table and copies the current snapshot. A rerun of the latest hour reloads that snapshot. Do not rerun an older hour after a newer hour has loaded, or the dimensions will move backward to the older snapshot.
- `deal_f` is copied into `deal_f_stage` with `REPLACE`, then rows previously recorded in `etl_deal_f_batch` for that `batch_date` and `batch_hour` are deleted from `deal_f` and the batch table, and the stage rows are inserted. A second run of the same hour replaces that hour's facts and leaves other hours in place.

## Example queries

These are the checks in `redshift/redshift.sql`. They are not results. Paste command output in the Results section after you run them.

Deals with poster and store:

```sql
SELECT *
FROM public.deal_f f
INNER JOIN public.dim_deal_finder df ON df.deal_finder_key = f.deal_finder_key
INNER JOIN public.dim_store ds ON ds.store_key = f.store_key;
```

Deals with more than 1000 views, highest first:

```sql
SELECT f.title, ds.store, f.views
FROM public.deal_f f
INNER JOIN public.dim_store ds ON ds.store_key = f.store_key
WHERE f.views > 1000
ORDER BY f.views DESC;
```

Posters with more than 1000 views, highest first:

```sql
SELECT df.deal_finder, SUM(f.views) AS views
FROM public.deal_f f
INNER JOIN public.dim_deal_finder df ON df.deal_finder_key = f.deal_finder_key
GROUP BY df.deal_finder
HAVING SUM(f.views) > 1000
ORDER BY views DESC;
```

Stores whose address changed inside the dimension:

```sql
WITH CTE AS (
    SELECT
        f.title,
        COUNT(DISTINCT ds.store_address) OVER (PARTITION BY ds.store) AS count_distinct_store_address
    FROM public.deal_f f
    INNER JOIN public.dim_store ds ON ds.store_key = f.store_key
)
SELECT * FROM CTE WHERE count_distinct_store_address >= 2;
```

Stores with more than one address version:

```sql
WITH CTE AS (
    SELECT
        f.title,
        ds.store,
        ds.start_date,
        ds.end_date,
        DENSE_RANK() OVER (PARTITION BY ds.store ORDER BY ds.store_address) AS store_rank
    FROM public.deal_f f
    INNER JOIN public.dim_store ds ON ds.store_key = f.store_key
),
CTE_RANK AS (
    SELECT *, MAX(store_rank) OVER (PARTITION BY store) AS distinct_count
    FROM CTE
)
SELECT DISTINCT store FROM CTE_RANK WHERE distinct_count >= 2;
```

## Results

This repository was not executed against a live AWS account. There is no row count, timing, or screenshot here.

After a real run, paste the query output below.

```
paste query output here
```

## What you must set before a run

- `S3_BUCKET` to a bucket you own
- `CDK_DEFAULT_ACCOUNT` before `cdk deploy` (`xxxx` is not a real account)
- `EMR_EXECUTION_ROLE_ARN` and `REDSHIFT_IAM_ROLE_ARN`
- Airflow connections `aws_conn` and `redshift_default`
- Redshift cluster associated with the COPY role, and network access from MWAA or from your machine if you load from the local scheduler
- Scrapy can reach `https://slickdeals.net/` from the worker
