# Slickdeals ETL

Hourly pipeline that crawls [Slickdeals](https://slickdeals.net/), lands raw JSON in S3, tags each deal with a shopping-tag list from OpenAI, builds a deal fact table and two dimensions with Spark on EMR Serverless, and loads the current partition into Redshift for analysis.

Scrapy collects each deal card and its detail page. The tagging step asks the model for 3-5 shopping tags from the editor's note or description and writes `deal_tags` Parquet for that hour. Spark maintains `dim_deal_finder` and a slowly changing `dim_store`, then writes `deal_f` as Parquet partitioned by the Airflow logical date and hour. Redshift replaces the dimension tables with that snapshot and merges the fact and tag rows so a rerun of the same hour does not duplicate them.

## Architecture

```mermaid
flowchart LR
  spider[Scrapy spider]
  raw["S3 raw/date=/hour=/deals.json"]
  tags["S3 deal_tags Parquet"]
  emr[EMR Serverless Spark]
  dims["S3 dim_deal_finder and dim_store Parquet"]
  fact["S3 deal_f Parquet"]
  rs[Redshift]
  checks[SQL checks]

  spider --> raw
  raw --> tags
  raw --> emr
  emr --> dims
  emr --> fact
  tags --> rs
  dims --> rs
  fact --> rs
  rs --> checks
```

One Airflow DAG, `slickdeals_pipeline`, runs the chain. It is hourly (`0 * * * *`) with catchup off. The logical date (`data_interval_start`) is the partition: `date=YYYY-MM-DD/hour=H`. The previous hour is the prior dimension snapshot and the prior raw file. Spark overwrites only the current partition.

## Tech stack

- Scrapy for the crawl
- OpenAI Responses API for shopping tags (`gpt-5-nano` unless `OPENAI_MODEL` is set)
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
| `public.deal_tags` | one row per title and tag for an hour | `title` joins to `deal_f.title`. A failed call is stored with a null `tag` |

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
| `OPENAI_API_KEY` | empty | API key. Also accepted as the password or `api_key` extra on the Airflow connection `OPENAI_CONN_ID` |
| `OPENAI_MODEL` | `gpt-5-nano` | Responses API model |
| `OPENAI_CONN_ID` | `openai_default` | Connection used when `OPENAI_API_KEY` is unset |
| `OPENAI_BATCH_SIZE` | `8` | Deals requested together |
| `OPENAI_CONCURRENCY` | `4` | Parallel requests inside a batch |
| `OPENAI_MAX_RETRIES` | `3` | Attempts per deal |
| `OPENAI_TIMEOUT_SECONDS` | `30` | Client timeout |
| `OPENAI_BACKOFF_SECONDS` | `1` | Base delay; each retry doubles it |
| `OPENAI_MAX_FAILURE_RATE` | `0.2` | The task fails only when failed attempts / attempts is above this |
| `OPENAI_MAX_ITEMS` | `200` | Cap on new deals sent to the model in one hour |
| `OPENAI_TAG_COVERAGE_MIN` | `0.5` | Minimum share of titles in the hour that have a non-null tag |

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
3. The environment stack creates the bucket, uploads DAGs, the Scrapy project, Spark jobs, and `requires/requirements.txt` (Scrapy, OpenAI, and PyArrow), and starts MWAA.
4. On MWAA, set the same names as Airflow Variables or environment configuration: `S3_BUCKET`, `EMR_EXECUTION_ROLE_ARN`, `REDSHIFT_IAM_ROLE_ARN`, and the two connection ids if you do not use the defaults.
5. Attach `REDSHIFT_IAM_ROLE_ARN` to the Redshift cluster with read access to `raw/` and `data_warehouse/`.
6. The EMR execution role needs read/write on the bucket and read on the EMR Serverless logs prefix `airflow_logs/`.
7. Unpause `slickdeals_pipeline`.

CDK bucket uploads and the DAG upload task both write `spark_etl/dim_job.py` and `spark_etl/fact_job.py`. The DAG upload runs only when `SPARK_JOBS_DIR` exists on the worker, which it does in the local image and not on MWAA. MWAA uses the CDK upload.

## Tagging

After the raw JSON for the hour is in S3, `tag_deals` reads that file. It skips deals with no editor's note and no description, skips titles already tagged in the previous hour, and stops at `OPENAI_MAX_ITEMS`. Remaining deals are sent in batches. Requests inside a batch run concurrently. Each deal is retried with exponential backoff. The client timeout is `OPENAI_TIMEOUT_SECONDS`, and the SDK's own retries are off so only this loop retries.

The model is asked for 3-5 comma-separated shopping tags. The text is split on commas and newlines, lowercased, trimmed, de-duplicated, and capped at 5. A deal that still fails is written with a null tag. The task raises only when the failure rate is strictly greater than `OPENAI_MAX_FAILURE_RATE`. Zero deals to tag is a success and writes an empty Parquet file.

Output is `s3://$S3_BUCKET/data_warehouse/deal_tags/date=YYYY-MM-DD/hour=H/tags.parquet` with `title`, `tag`, `date_key`, `batch_date`, and `batch_hour`. `title` is the join key to `deal_f`. Redshift replaces `deal_tags_stage` from that prefix, deletes `deal_tags` rows for that `batch_date` and `batch_hour`, and inserts the stage rows. `check_tag_coverage` fails when the share of titles with a real tag in that hour is below `OPENAI_TAG_COVERAGE_MIN`.

The key is never written into the DAG or into XCom. Set `OPENAI_API_KEY`, or create connection `openai_default` with the key as the password.

## Data quality

Spark fails the EMR step before writing if:

- `dim_deal_finder.deal_finder_key` or `deal_finder` is not unique
- `dim_store.store_key` is not unique
- more than one open `dim_store` row exists for a store (`end_date = 99991231`)
- any `deal_f.title` is null or blank
- more than half of `deal_f.deal_price` values are null

After the Redshift load, `check_dimension_keys` and `check_fact_nulls` run the same rules in SQL and fail the task when the query returns 0. `check_tag_coverage` fails when this hour's tagged titles fall below `OPENAI_TAG_COVERAGE_MIN`.

## Idempotency

- Raw JSON for the hour is uploaded with replace.
- Dimension and fact Parquet paths are written with Spark `overwrite`, so only that `date=/hour=` directory is replaced. `_SUCCESS` markers are turned off so Redshift `COPY` of the directory stays Parquet-only.
- `dim_deal_finder` and `dim_store` are loaded with `S3ToRedshiftOperator` `method=REPLACE`, which truncates the table and copies the current snapshot. A rerun of the latest hour reloads that snapshot. Do not rerun an older hour after a newer hour has loaded, or the dimensions will move backward to the older snapshot.
- `deal_f` is copied into `deal_f_stage` with `REPLACE`, then rows previously recorded in `etl_deal_f_batch` for that `batch_date` and `batch_hour` are deleted from `deal_f` and the batch table, and the stage rows are inserted. A second run of the same hour replaces that hour's facts and leaves other hours in place.
- `deal_tags` uses the same hour key on the table itself: delete `batch_date`/`batch_hour`, then insert the new stage rows.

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

Most common tags:

```sql
SELECT tag, COUNT(*) AS deal_count
FROM public.deal_tags
WHERE tag IS NOT NULL
GROUP BY tag
ORDER BY deal_count DESC;
```

Average deal price by tag:

```sql
SELECT t.tag, AVG(f.deal_price) AS avg_deal_price
FROM public.deal_tags t
INNER JOIN public.deal_f f ON f.title = t.title
WHERE t.tag IS NOT NULL
GROUP BY t.tag
ORDER BY avg_deal_price DESC;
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
- `OPENAI_API_KEY`, or an Airflow connection `openai_default` whose password is the key. Tagging is skipped only when the hour has no new text; otherwise a missing key fails the task
- Airflow connections `aws_conn` and `redshift_default`
- Redshift cluster associated with the COPY role, and network access from MWAA or from your machine if you load from the local scheduler
- Scrapy can reach `https://slickdeals.net/` from the worker
