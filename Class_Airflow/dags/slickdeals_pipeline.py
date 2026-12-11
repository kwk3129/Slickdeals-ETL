import os
import subprocess
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.emr import (
    EmrServerlessCreateApplicationOperator,
    EmrServerlessDeleteApplicationOperator,
    EmrServerlessStartJobOperator,
)
from airflow.providers.amazon.aws.transfers.s3_to_redshift import S3ToRedshiftOperator
from airflow.providers.common.sql.operators.sql import SQLCheckOperator

from slickdeals_config import (
    DEFAULTS,
    load_settings,
    raw_key,
    require_aws,
    shift_hour,
    warehouse_key,
)


def current_context():
    try:
        from airflow.sdk import get_current_context
    except ImportError:
        from airflow.operators.python import get_current_context
    return get_current_context()


def prepare_run():
    context = current_context()
    settings = require_aws(load_settings())
    logical = context.get("data_interval_start") or context["logical_date"]
    run_date = logical.strftime("%Y-%m-%d")
    run_hour = logical.hour
    prev_date, prev_hour = shift_hour(run_date, run_hour, -1)
    payload = {
        "bucket": settings["S3_BUCKET"],
        "run_date": run_date,
        "run_hour": run_hour,
        "prev_date": prev_date,
        "prev_hour": prev_hour,
        "raw_prefix": settings["RAW_PREFIX"],
        "warehouse_prefix": settings["WAREHOUSE_PREFIX"],
        "emr_role": settings["EMR_EXECUTION_ROLE_ARN"],
        "redshift_role": settings["REDSHIFT_IAM_ROLE_ARN"],
        "aws_conn_id": settings["AWS_CONN_ID"],
        "redshift_conn_id": settings["REDSHIFT_CONN_ID"],
        "emr_release": settings["EMR_RELEASE_LABEL"],
        "raw_key": raw_key(settings["RAW_PREFIX"], run_date, run_hour),
        "dim_deal_finder_key": warehouse_key(
            settings["WAREHOUSE_PREFIX"], "dim_deal_finder", run_date, run_hour
        ),
        "dim_store_key": warehouse_key(
            settings["WAREHOUSE_PREFIX"], "dim_store", run_date, run_hour
        ),
        "deal_f_key": warehouse_key(
            settings["WAREHOUSE_PREFIX"], "deal_f", run_date, run_hour
        ),
        "deal_tags_key": warehouse_key(
            settings["WAREHOUSE_PREFIX"], "deal_tags", run_date, run_hour
        ),
        "tag_coverage_min": settings["OPENAI_TAG_COVERAGE_MIN"],
    }
    task_instance = context.get("ti") or context["task_instance"]
    for key, value in payload.items():
        task_instance.xcom_push(key=key, value=value)
    return payload


def upload_spark_jobs():
    settings = require_aws(load_settings())
    jobs_dir = settings["SPARK_JOBS_DIR"]
    if not os.path.isdir(jobs_dir):
        return
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    hook = S3Hook(aws_conn_id=settings["AWS_CONN_ID"])
    for name in ("dim_job.py", "fact_job.py"):
        hook.load_file(
            filename=os.path.join(jobs_dir, name),
            key=f"spark_etl/{name}",
            bucket_name=settings["S3_BUCKET"],
            replace=True,
        )


def _download_prefix(client, bucket, prefix, dest):
    paginator = client.get_paginator("list_objects_v2")
    found = False
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith("/"):
                continue
            found = True
            relative = key[len(prefix) :].lstrip("/")
            target = os.path.join(dest, relative)
            os.makedirs(os.path.dirname(target), exist_ok=True)
            client.download_file(bucket, key, target)
    return found


def crawl_to_s3(raw_key_value):
    settings = require_aws(load_settings())
    workdir = settings["SCRAPY_PROJECT_DIR"]
    if not os.path.isfile(os.path.join(workdir, "scrapy.cfg")):
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook

        workdir = "/tmp/slickdeals"
        os.makedirs(workdir, exist_ok=True)
        hook = S3Hook(aws_conn_id=settings["AWS_CONN_ID"])
        found = _download_prefix(hook.get_conn(), settings["S3_BUCKET"], "slickdeals/", workdir)
        if not found:
            raise FileNotFoundError("s3://%s/slickdeals/ is empty" % settings["S3_BUCKET"])
    output_path = "/tmp/deals.json"
    if os.path.exists(output_path):
        os.remove(output_path)
    subprocess.check_call(
        ["scrapy", "crawl", "slickdeals", "-o", output_path],
        cwd=workdir,
    )
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    hook = S3Hook(aws_conn_id=settings["AWS_CONN_ID"])
    hook.load_file(
        filename=output_path,
        key=raw_key_value,
        bucket_name=settings["S3_BUCKET"],
        replace=True,
    )


def resolve_openai_api_key(settings):
    key = settings.get("OPENAI_API_KEY") or ""
    if key:
        return key
    try:
        from airflow.sdk import BaseHook
    except ImportError:
        try:
            from airflow.hooks.base import BaseHook
        except ImportError:
            return ""
    try:
        connection = BaseHook.get_connection(settings.get("OPENAI_CONN_ID") or "openai_default")
    except Exception:
        return ""
    if connection.password:
        return connection.password
    try:
        extra = connection.extra_dejson or {}
    except Exception:
        extra = {}
    return extra.get("api_key") or extra.get("openai_api_key") or ""


def previous_tag_titles(client, bucket, key):
    from botocore.exceptions import ClientError
    import io
    import pyarrow.parquet as pq
    from slickdeals_tags import tagged_titles

    try:
        body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    except ClientError as error:
        code = str(error.response.get("Error", {}).get("Code", ""))
        if code in ("404", "NoSuchKey", "NotFound"):
            return set()
        raise
    table = pq.read_table(io.BytesIO(body))
    return tagged_titles(table.to_pylist())


def write_tag_parquet(rows, path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    schema = pa.schema(
        [
            ("title", pa.string()),
            ("tag", pa.string()),
            ("date_key", pa.int64()),
            ("batch_date", pa.string()),
            ("batch_hour", pa.int32()),
        ]
    )
    table = pa.Table.from_pylist(rows, schema=schema)
    pq.write_table(table, path)


def tag_hour(raw_key_value, prev_date, prev_hour, run_date, run_hour):
    settings = require_aws(load_settings())
    from airflow.providers.amazon.aws.hooks.s3 import S3Hook
    from slickdeals_tags import (
        failure_rate_exceeded,
        load_deals,
        select_deals_to_tag,
        tag_deals,
    )

    hook = S3Hook(aws_conn_id=settings["AWS_CONN_ID"])
    client = hook.get_conn()
    bucket = settings["S3_BUCKET"]
    raw_body = client.get_object(Bucket=bucket, Key=raw_key_value)["Body"].read()
    deals = load_deals(raw_body)
    previous_key = warehouse_key(
        settings["WAREHOUSE_PREFIX"], "deal_tags", prev_date, prev_hour
    ) + "tags.parquet"
    already = previous_tag_titles(client, bucket, previous_key)
    selected = select_deals_to_tag(deals, already, settings["OPENAI_MAX_ITEMS"])
    rows = []
    if selected:
        api_key = resolve_openai_api_key(settings)
        if not api_key:
            raise ValueError("Missing configuration: OPENAI_API_KEY")
        from openai import OpenAI

        sdk = OpenAI(
            api_key=api_key,
            timeout=float(settings["OPENAI_TIMEOUT_SECONDS"]),
            max_retries=0,
        )
        rows, failed, attempted = tag_deals(
            selected,
            sdk,
            settings["OPENAI_MODEL"],
            settings["OPENAI_BATCH_SIZE"],
            settings["OPENAI_CONCURRENCY"],
            settings["OPENAI_MAX_RETRIES"],
            settings["OPENAI_BACKOFF_SECONDS"],
            run_date,
            run_hour,
        )
        if failure_rate_exceeded(failed, attempted, settings["OPENAI_MAX_FAILURE_RATE"]):
            raise RuntimeError(
                "tag failure rate %s/%s exceeds %s"
                % (failed, attempted, settings["OPENAI_MAX_FAILURE_RATE"])
            )
    output_key = warehouse_key(
        settings["WAREHOUSE_PREFIX"], "deal_tags", run_date, run_hour
    ) + "tags.parquet"
    local_path = "/tmp/deal_tags.parquet"
    write_tag_parquet(rows, local_path)
    hook.load_file(filename=local_path, key=output_key, bucket_name=bucket, replace=True)


def redshift_hook():
    from airflow.providers.amazon.aws.hooks.redshift_sql import RedshiftSQLHook

    return RedshiftSQLHook(redshift_conn_id=load_settings()["REDSHIFT_CONN_ID"])


def ensure_tables():
    statements = [
        """
        CREATE TABLE IF NOT EXISTS public.deal_f (
            title character varying(256) ENCODE lzo,
            editors_note character varying(5000) ENCODE lzo,
            date_key BIGINT,
            deal_price FLOAT8,
            original_price FLOAT8,
            deal_finder_key character varying(256) ENCODE lzo,
            store_key character varying(256) ENCODE lzo,
            is_initial_read bool,
            comment_count character varying(256) ENCODE lzo,
            views FLOAT8,
            vote_count character varying(256) ENCODE lzo
        ) DISTSTYLE AUTO
        """,
        """
        CREATE TABLE IF NOT EXISTS public.dim_deal_finder (
            deal_finder character varying(256) ENCODE lzo,
            deal_finder_key character varying(256) ENCODE lzo
        ) DISTSTYLE AUTO
        """,
        """
        CREATE TABLE IF NOT EXISTS public.dim_store (
            store character varying(256) ENCODE lzo,
            store_key character varying(256) ENCODE lzo,
            store_address character varying(256) ENCODE lzo,
            start_date BIGINT,
            end_date BIGINT
        ) DISTSTYLE AUTO
        """,
        """
        CREATE TABLE IF NOT EXISTS public.deal_f_stage (
            title character varying(256) ENCODE lzo,
            editors_note character varying(5000) ENCODE lzo,
            date_key BIGINT,
            deal_price FLOAT8,
            original_price FLOAT8,
            deal_finder_key character varying(256) ENCODE lzo,
            store_key character varying(256) ENCODE lzo,
            is_initial_read bool,
            comment_count character varying(256) ENCODE lzo,
            views FLOAT8,
            vote_count character varying(256) ENCODE lzo
        ) DISTSTYLE AUTO
        """,
        """
        CREATE TABLE IF NOT EXISTS public.deal_tags (
            title character varying(256),
            tag character varying(128),
            date_key BIGINT,
            batch_date character varying(10),
            batch_hour INTEGER
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS public.deal_tags_stage (
            title character varying(256),
            tag character varying(128),
            date_key BIGINT,
            batch_date character varying(10),
            batch_hour INTEGER
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS public.etl_deal_f_batch (
            title character varying(256),
            date_key BIGINT,
            deal_finder_key character varying(256),
            store_key character varying(256),
            is_initial_read bool,
            comment_count character varying(256),
            views FLOAT8,
            vote_count character varying(256),
            batch_date character varying(10),
            batch_hour INTEGER
        )
        """,
    ]
    redshift_hook().run(statements, autocommit=True)


def merge_deal_f(run_date, run_hour):
    hour = int(run_hour)
    day = str(run_date)
    redshift_hook().run(
        [
            f"""
            DELETE FROM public.deal_f
            USING public.etl_deal_f_batch b
            WHERE b.batch_date = '{day}'
              AND b.batch_hour = {hour}
              AND public.deal_f.title = b.title
              AND public.deal_f.date_key = b.date_key
              AND public.deal_f.is_initial_read = b.is_initial_read
              AND COALESCE(public.deal_f.deal_finder_key, '') = COALESCE(b.deal_finder_key, '')
              AND COALESCE(public.deal_f.store_key, '') = COALESCE(b.store_key, '')
              AND COALESCE(public.deal_f.views, -1) = COALESCE(b.views, -1)
              AND COALESCE(public.deal_f.vote_count, '') = COALESCE(b.vote_count, '')
              AND COALESCE(public.deal_f.comment_count, '') = COALESCE(b.comment_count, '')
            """,
            f"""
            DELETE FROM public.etl_deal_f_batch
            WHERE batch_date = '{day}' AND batch_hour = {hour}
            """,
            """
            INSERT INTO public.deal_f (
                title, editors_note, date_key, deal_price, original_price,
                deal_finder_key, store_key, is_initial_read, comment_count, views, vote_count
            )
            SELECT
                title, editors_note, date_key, deal_price, original_price,
                deal_finder_key, store_key, is_initial_read, comment_count, views, vote_count
            FROM public.deal_f_stage
            """,
            f"""
            INSERT INTO public.etl_deal_f_batch (
                title, date_key, deal_finder_key, store_key, is_initial_read,
                comment_count, views, vote_count, batch_date, batch_hour
            )
            SELECT
                title, date_key, deal_finder_key, store_key, is_initial_read,
                comment_count, views, vote_count, '{day}', {hour}
            FROM public.deal_f_stage
            """,
        ],
        autocommit=True,
    )


def merge_deal_tags(run_date, run_hour):
    hour = int(run_hour)
    day = str(run_date)
    redshift_hook().run(
        [
            f"""
            DELETE FROM public.deal_tags
            WHERE batch_date = '{day}' AND batch_hour = {hour}
            """,
            """
            INSERT INTO public.deal_tags (title, tag, date_key, batch_date, batch_hour)
            SELECT title, tag, date_key, batch_date, batch_hour
            FROM public.deal_tags_stage
            """,
        ],
        autocommit=True,
    )


def pull(key):
    return "{{ ti.xcom_pull(task_ids='prepare_run', key='%s') }}" % key


def spark_driver(script_name):
    return {
        "sparkSubmit": {
            "entryPoint": "s3://%s/spark_etl/%s" % (pull("bucket"), script_name),
            "entryPointArguments": [
                "--bucket",
                pull("bucket"),
                "--run-date",
                pull("run_date"),
                "--run-hour",
                pull("run_hour"),
                "--prev-date",
                pull("prev_date"),
                "--prev-hour",
                pull("prev_hour"),
                "--raw-prefix",
                pull("raw_prefix"),
                "--warehouse-prefix",
                pull("warehouse_prefix"),
            ],
        }
    }


def parsed_setting(name):
    return os.environ.get(name) or DEFAULTS[name]

MONITORING = {
    "monitoringConfiguration": {
        "s3MonitoringConfiguration": {
            "logUri": "s3://%s/airflow_logs/" % pull("bucket")
        }
    },
    "applicationConfiguration": [
        {
            "classification": "spark-defaults",
            "properties": {
                "spark.driver.cores": "1",
                "spark.executor.cores": "2",
                "spark.executor.instances": "2",
                "spark.driver.memory": "4G",
                "spark.executor.memory": "4G",
                "spark.dynamicAllocation.enabled": "false",
            },
        }
    ],
}

with DAG(
    dag_id="slickdeals_pipeline",
    schedule="0 * * * *",
    start_date=datetime(2024, 10, 4),
    catchup=False,
    tags=["slickdeals"],
    default_args={"owner": "airflow", "retries": 1},
) as dag:
    prepare = PythonOperator(task_id="prepare_run", python_callable=prepare_run)
    crawl = PythonOperator(
        task_id="crawl_slickdeals",
        python_callable=crawl_to_s3,
        op_kwargs={"raw_key_value": pull("raw_key")},
    )
    upload_jobs = PythonOperator(task_id="upload_spark_jobs", python_callable=upload_spark_jobs)
    tag_deals_task = PythonOperator(
        task_id="tag_deals",
        python_callable=tag_hour,
        op_kwargs={
            "raw_key_value": pull("raw_key"),
            "prev_date": pull("prev_date"),
            "prev_hour": pull("prev_hour"),
            "run_date": pull("run_date"),
            "run_hour": pull("run_hour"),
        },
    )
    create_app = EmrServerlessCreateApplicationOperator(
        task_id="create_spark_app",
        job_type="SPARK",
        release_label=parsed_setting("EMR_RELEASE_LABEL"),
        config={"name": "slickdeals_pipeline"},
        aws_conn_id=pull("aws_conn_id"),
    )
    dim_job = EmrServerlessStartJobOperator(
        task_id="dim_job",
        application_id=create_app.output,
        execution_role_arn=pull("emr_role"),
        job_driver=spark_driver("dim_job.py"),
        configuration_overrides=MONITORING,
        aws_conn_id=pull("aws_conn_id"),
    )
    fact_job = EmrServerlessStartJobOperator(
        task_id="fact_job",
        application_id=create_app.output,
        execution_role_arn=pull("emr_role"),
        job_driver=spark_driver("fact_job.py"),
        configuration_overrides=MONITORING,
        aws_conn_id=pull("aws_conn_id"),
    )
    delete_app = EmrServerlessDeleteApplicationOperator(
        task_id="delete_spark_app",
        application_id=create_app.output,
        trigger_rule="all_done",
        aws_conn_id=pull("aws_conn_id"),
    )
    tables = PythonOperator(task_id="ensure_redshift_tables", python_callable=ensure_tables)
    load_dim_deal_finder = S3ToRedshiftOperator(
        task_id="load_dim_deal_finder",
        schema="public",
        table="dim_deal_finder",
        s3_bucket=pull("bucket"),
        s3_key=pull("dim_deal_finder_key"),
        redshift_conn_id=pull("redshift_conn_id"),
        aws_conn_id=pull("aws_conn_id"),
        copy_options=["FORMAT AS PARQUET"],
        method="REPLACE",
        autocommit=True,
    )
    load_dim_store = S3ToRedshiftOperator(
        task_id="load_dim_store",
        schema="public",
        table="dim_store",
        s3_bucket=pull("bucket"),
        s3_key=pull("dim_store_key"),
        redshift_conn_id=pull("redshift_conn_id"),
        aws_conn_id=pull("aws_conn_id"),
        copy_options=["FORMAT AS PARQUET"],
        method="REPLACE",
        autocommit=True,
    )
    load_deal_f_stage = S3ToRedshiftOperator(
        task_id="load_deal_f_stage",
        schema="public",
        table="deal_f_stage",
        s3_bucket=pull("bucket"),
        s3_key=pull("deal_f_key"),
        redshift_conn_id=pull("redshift_conn_id"),
        aws_conn_id=pull("aws_conn_id"),
        copy_options=["FORMAT AS PARQUET"],
        method="REPLACE",
        autocommit=True,
    )
    merge = PythonOperator(
        task_id="merge_deal_f",
        python_callable=merge_deal_f,
        op_kwargs={"run_date": pull("run_date"), "run_hour": pull("run_hour")},
    )
    load_deal_tags_stage = S3ToRedshiftOperator(
        task_id="load_deal_tags_stage",
        schema="public",
        table="deal_tags_stage",
        s3_bucket=pull("bucket"),
        s3_key=pull("deal_tags_key"),
        redshift_conn_id=pull("redshift_conn_id"),
        aws_conn_id=pull("aws_conn_id"),
        copy_options=["FORMAT AS PARQUET"],
        method="REPLACE",
        autocommit=True,
    )
    merge_tags = PythonOperator(
        task_id="merge_deal_tags",
        python_callable=merge_deal_tags,
        op_kwargs={"run_date": pull("run_date"), "run_hour": pull("run_hour")},
    )
    check_tags = SQLCheckOperator(
        task_id="check_tag_coverage",
        conn_id=pull("redshift_conn_id"),
        sql="""
        SELECT CASE
            WHEN titles = 0 THEN 1
            WHEN tagged::float / titles >= {{ ti.xcom_pull(task_ids='prepare_run', key='tag_coverage_min') }} THEN 1
            ELSE 0 END
        FROM (
            SELECT
                COUNT(DISTINCT title) AS titles,
                COUNT(DISTINCT CASE WHEN tag IS NOT NULL AND tag <> '' THEN title END) AS tagged
            FROM public.deal_tags
            WHERE batch_date = '{{ ti.xcom_pull(task_ids='prepare_run', key='run_date') }}'
              AND batch_hour = {{ ti.xcom_pull(task_ids='prepare_run', key='run_hour') }}
        ) checks
        """,
    )
    check_dims = SQLCheckOperator(
        task_id="check_dimension_keys",
        conn_id=pull("redshift_conn_id"),
        sql="""
        SELECT CASE
            WHEN finder_rows = finder_keys
             AND finder_rows = finder_names
             AND store_rows = store_keys
             AND open_store_dupes = 0
            THEN 1 ELSE 0 END
        FROM (
            SELECT
                (SELECT COUNT(*) FROM public.dim_deal_finder) AS finder_rows,
                (SELECT COUNT(DISTINCT deal_finder_key) FROM public.dim_deal_finder) AS finder_keys,
                (SELECT COUNT(DISTINCT deal_finder) FROM public.dim_deal_finder) AS finder_names,
                (SELECT COUNT(*) FROM public.dim_store) AS store_rows,
                (SELECT COUNT(DISTINCT store_key) FROM public.dim_store) AS store_keys,
                (
                    SELECT COUNT(*) FROM (
                        SELECT store
                        FROM public.dim_store
                        WHERE end_date = 99991231
                        GROUP BY store
                        HAVING COUNT(*) > 1
                    ) open_stores
                ) AS open_store_dupes
        ) checks
        """,
    )
    check_fact = SQLCheckOperator(
        task_id="check_fact_nulls",
        conn_id=pull("redshift_conn_id"),
        sql="""
        SELECT CASE
            WHEN rows = 0 THEN 1
            WHEN blank_titles > 0 THEN 0
            WHEN price_nulls::float / NULLIF(rows, 0) <= 0.5 THEN 1
            ELSE 0 END
        FROM (
            SELECT
                COUNT(*) AS rows,
                SUM(CASE WHEN title IS NULL OR title = '' THEN 1 ELSE 0 END) AS blank_titles,
                SUM(CASE WHEN deal_price IS NULL THEN 1 ELSE 0 END) AS price_nulls
            FROM public.deal_f
        ) checks
        """,
    )

    prepare >> crawl
    prepare >> upload_jobs
    [crawl, upload_jobs] >> create_app >> dim_job >> fact_job
    crawl >> tag_deals_task
    fact_job >> delete_app
    [fact_job, tables] >> load_dim_deal_finder
    [fact_job, tables] >> load_dim_store
    [fact_job, tables] >> load_deal_f_stage >> merge
    [tag_deals_task, tables] >> load_deal_tags_stage >> merge_tags >> check_tags
    [load_dim_deal_finder, load_dim_store, merge] >> check_dims
    merge >> check_fact
    prepare >> tables
