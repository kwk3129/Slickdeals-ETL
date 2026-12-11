import os
from datetime import datetime, timedelta

DEFAULTS = {
    "S3_BUCKET": "slickdeals-etl-bucket",
    "AWS_REGION": "us-west-2",
    "EMR_EXECUTION_ROLE_ARN": "",
    "REDSHIFT_IAM_ROLE_ARN": "",
    "AWS_CONN_ID": "aws_conn",
    "REDSHIFT_CONN_ID": "redshift_default",
    "MWAA_ENV": "slickdeals-mwaa",
    "SCRAPY_PROJECT_DIR": "/opt/airflow",
    "SPARK_JOBS_DIR": "",
    "RAW_PREFIX": "raw",
    "WAREHOUSE_PREFIX": "data_warehouse",
    "EMR_RELEASE_LABEL": "emr-6.7.0",
    "OPENAI_API_KEY": "",
    "OPENAI_MODEL": "gpt-5-nano",
    "OPENAI_CONN_ID": "openai_default",
    "OPENAI_BATCH_SIZE": "8",
    "OPENAI_CONCURRENCY": "4",
    "OPENAI_MAX_RETRIES": "3",
    "OPENAI_TIMEOUT_SECONDS": "30",
    "OPENAI_BACKOFF_SECONDS": "1",
    "OPENAI_MAX_FAILURE_RATE": "0.2",
    "OPENAI_MAX_ITEMS": "200",
    "OPENAI_TAG_COVERAGE_MIN": "0.5",
}

REQUIRED_FOR_AWS = (
    "S3_BUCKET",
    "EMR_EXECUTION_ROLE_ARN",
    "REDSHIFT_IAM_ROLE_ARN",
)


def _from_airflow_variable(name):
    try:
        from airflow.sdk import Variable
    except ImportError:
        try:
            from airflow.models import Variable
        except ImportError:
            return ""
    try:
        return Variable.get(name, default_var="") or ""
    except Exception:
        return ""


def load_settings():
    settings = {}
    for name, default in DEFAULTS.items():
        env_value = os.environ.get(name)
        if env_value:
            settings[name] = env_value
            continue
        variable_value = _from_airflow_variable(name)
        settings[name] = variable_value or default
    if not settings["SPARK_JOBS_DIR"]:
        settings["SPARK_JOBS_DIR"] = default_spark_jobs_dir()
    return settings


def require_aws(settings):
    missing = [name for name in REQUIRED_FOR_AWS if not settings.get(name)]
    if missing:
        raise ValueError("Missing configuration: " + ", ".join(missing))
    return settings


def default_spark_jobs_dir():
    packaged = "/opt/airflow/spark-etl/jobs"
    if os.path.isdir(packaged):
        return packaged
    return os.path.abspath(
        os.path.join(os.path.dirname(__file__), "..", "..", "spark-etl", "jobs")
    )


def shift_hour(run_date, run_hour, hours):
    current = datetime.strptime(str(run_date), "%Y-%m-%d").replace(
        hour=int(run_hour), minute=0, second=0, microsecond=0
    )
    moved = current + timedelta(hours=hours)
    return moved.strftime("%Y-%m-%d"), moved.hour


def raw_key(prefix, day, hour):
    return f"{prefix}/date={day}/hour={int(hour)}/deals.json"


def warehouse_key(prefix, table, day, hour):
    return f"{prefix}/{table}/date={day}/hour={int(hour)}/"
