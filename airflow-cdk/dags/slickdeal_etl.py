from airflow.models import DAG
from datetime import datetime, timedelta
from airflow.operators.bash import BashOperator
args = {
    'owner': 'Airflow',
    'start_date': datetime(2024, 10, 2),
    'depends_on_past': True,
    'retries': 1
}
dag = DAG(
    dag_id='slickdeal_etl',
    schedule='*/60 * * * *',
    default_args=args,
    catchup=False,
    tags=['slickdeal']
)

move_project_task = BashOperator(
    task_id='move_project',
    bash_command='aws s3 cp s3://airflow-20240924/slickdeals/  /tmp/ --recursive;',
    dag=dag
)


slickdeal_task = BashOperator(
    task_id='crawl_slickdeal',
    bash_command='cd /tmp/slickdeals/; scrapy crawl slickdeals',
    dag=dag
)

move_project_task>>slickdeal_task