FROM apache/airflow:2.9.0

WORKDIR /opt/airflow
ENV HF_HOME=/opt/airflow

RUN pip install scrapy
RUN pip install huggingface_hub
RUN pip install transformers
RUN pip install torch
# RUN chown 777 /home/airflow/.cache/huggingface

RUN pip install apache-airflow-providers-amazon~=6.0
RUN pip install boto3>=1.23.9,~=1.23

COPY --chown=user slickdeals /opt/airflow/