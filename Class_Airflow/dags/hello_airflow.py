from airflow.models import DAG
from datetime import datetime, timedelta
from airflow.operators.bash import BashOperator
args = {
    'owner': 'Airflow',
    'start_date': datetime(2025, 12, 1),
    'depends_on_past': True,
}
dag = DAG(
    dag_id='scheduler_interval_101',
    schedule='0 2 * * *',
    default_args=args,
    tags=['example']
)

hello_my_task = BashOperator(
    task_id='hello_task',
    bash_command='echo "hello_world"',
    dag=dag,
)

hello_my_task2 = BashOperator(
    task_id='hello_task2',
    bash_command='echo "hello_world again"',
    dag=dag,
)

hello_my_task3 = BashOperator(
    task_id='hello_task3',
    bash_command='echo "hello_world again"',
    dag=dag,
)

hello_my_task4 = BashOperator(
    task_id='hello_task4',
    bash_command='echo "hello_world again"',
    dag=dag,
)

hello_my_task >> [hello_my_task2, hello_my_task4] >> hello_my_task3