FROM apache/airflow:3.0.6

WORKDIR /opt/airflow

RUN pip install --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.0.6/constraints-3.12.txt" \
    scrapy \
    openai \
    pyarrow \
    apache-airflow-providers-amazon

COPY --chown=airflow:root slickdeals /opt/airflow/
COPY --chown=airflow:root spark-etl/jobs /opt/airflow/spark-etl/jobs
