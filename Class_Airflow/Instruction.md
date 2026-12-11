## Airflow Installation Instruction

1. Install Docker 
2. Go to website https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html
3. run command `curl -LfO 'https://airflow.apache.org/docs/apache-airflow/3.0.4/docker-compose.yaml'`
4. run command 
```
mkdir -p ./dags ./logs ./plugins ./config
echo -e "AIRFLOW_UID=$(id -u)" > .env
```
5. run command `docker compose up airflow-init`
6. run command `docker compose up`
7. add your dag in dags folder and try to run
8. to access web UI: go to http://localhost:8080/home
9. user `airflow` as user name and password

## Deep Dive Airflow DB 

1. Show all the airflow tables
```sql
echo "select * from pg_catalog.pg_tables where schemaname='public';" | docker exec -i class_airflow-postgres-1 psql -U airflow
```

2. Run the following to see task_instance table
```sql
echo "select run_id, dag_id, task_id, start_date, duration from public.task_instance ORDER BY start_date DESC LIMIT 10" | docker exec -i class_airflow-postgres-1 psql -U airflow
```

2.2 You can also delete some task instance
```sql
echo "DELETE from public.task_instance WHERE dag_id = 'scheduler_interval_101'" | docker exec -i class_airflow-postgres-1 psql -U airflow

echo "DELETE from public.dag_run WHERE dag_id = 'scheduler_interval_101'" | docker exec -i class_airflow-postgres-1 psql -U airflow

echo "DELETE from public.job WHERE dag_id = 'scheduler_interval_101'" | docker exec -i class_airflow-postgres-1 psql -U airflow
```

3. Run the following to see dag_run table
```sql
echo "select dag_id, execution_date, start_date from public.dag_run LIMIT 10" | docker exec -i class_airflow-postgres-1 psql -U airflow
```


## Build a ETA using Airflow DAG with Popular Books Dataset

1. Download dataset https://www.kaggle.com/datasets/tanmay43sharma/goodreads-popular-books-dataset/code
2. Copy data into a folder called `data`
3. make sure the docker-composer.yaml also changed
4. Restart Airflow