from datetime import datetime
import os
from airflow import DAG
from airflow.providers.amazon.aws.operators.emr import (
    EmrServerlessCreateApplicationOperator,
    EmrServerlessStartJobOperator,
    EmrServerlessDeleteApplicationOperator,
)

# Replace these with your correct values
JOB_ROLE_ARN = "arn:aws:iam::148761655548:role/service-role/AmazonEMR-ExecutionRole-1728894180576"

DEFAULT_MONITORING_CONFIG = {
    "monitoringConfiguration": {
        "s3MonitoringConfiguration": {"logUri": f"s3://airflow-20240924/airflow_logs/"}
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
                "spark.dynamicAllocation.enabled": "false"
            }
        },
    ]
}

with DAG(
    dag_id="slickdeal_spark_etl",
    schedule_interval=None,
    start_date=datetime(2026, 2, 12),
    tags=["slickdeal"],
    catchup=False,
) as dag:
    create_app = EmrServerlessCreateApplicationOperator(
        task_id="create_spark_app",
        job_type="SPARK",
        release_label="emr-6.7.0",
        config={"name": "slickdeal_spark_etl"},
        aws_conn_id="aws_conn"
    )

    application_id = create_app.output

    dim_job_task = EmrServerlessStartJobOperator(
        task_id="dim_job",
        application_id=application_id,
        execution_role_arn=JOB_ROLE_ARN,
        job_driver={
            "sparkSubmit": {
                "entryPoint": "s3://airflow-20240924/spark_etl/dim_job.py",
            }
        },
        configuration_overrides=DEFAULT_MONITORING_CONFIG,
        aws_conn_id="aws_conn"
        # enable_application_ui_links=True,
    )

    fact_table_task = EmrServerlessStartJobOperator(
        task_id="fact_job",
        application_id=application_id,
        execution_role_arn=JOB_ROLE_ARN,
        job_driver={
            "sparkSubmit": {
                "entryPoint": "s3://airflow-20240924/spark_etl/fact_job.py",
            }
        },
        configuration_overrides=DEFAULT_MONITORING_CONFIG,
        aws_conn_id="aws_conn"
        # enable_application_ui_links=True,
    )

    delete_app = EmrServerlessDeleteApplicationOperator(
        task_id="delete_app",
        application_id=application_id,
        trigger_rule="all_done",
        aws_conn_id="aws_conn"
    )

    (create_app >> dim_job_task >> fact_table_task >> delete_app)
