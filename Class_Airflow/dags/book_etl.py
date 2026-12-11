from airflow.models import DAG
from datetime import datetime, timedelta
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
import pandas as pd

def get_top_author():
    ## Extraction
    dataFrame = pd.read_csv("/opt/airflow/data/books.csv")

    # Tranformation
    expanded_data = pd.DataFrame(columns=["Author","Avg. Rating"])
    author_ratings = dataFrame[["authors","average_rating"]]
    for i in range(len(author_ratings)):
        current = author_ratings.iloc[i]
        authors, rating = current.values
        for author in authors.split(","):
            expanded_data.loc[len(expanded_data)] = [author,rating]
    grouped_data = expanded_data.groupby(by="Author").mean()
    result = grouped_data.nlargest(10, "Avg. Rating")
    print(result)
    
    ## Load
    result.to_csv('/opt/airflow/data/top_authors.csv')

args = {
    'owner': 'Airflow',
    'start_date': datetime(2024, 7, 10),
    'depends_on_past': False,
}

dag = DAG(
    dag_id='book_etl',
    schedule='@once',
    default_args=args,
    tags=['example_book']
)

book_task = PythonOperator(
    task_id='book_etl',
    python_callable=get_top_author,
    dag=dag,
)

send_email_task = BashOperator(
    task_id='send_email',
    bash_command = 'echo "Send email"',
    dag=dag,
)

send_email_another_task = BashOperator(
    task_id='send_another_email',
    bash_command = 'echo "Send email 3"',
    dag=dag,
)

send_email_task2 = BashOperator(
    task_id='send_email2',
    bash_command = 'echo "Send email 2"',
    dag=dag,
)

book_task >> [send_email_task,send_email_another_task] >> send_email_task2