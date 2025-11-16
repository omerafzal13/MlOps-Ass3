FROM apache/airflow:2.9.1-python3.10

USER root

RUN apt-get update && \
    apt-get install -y git && \
    apt-get clean

USER airflow

RUN pip install --no-cache-dir \
    dvc \
    pandas \
    requests \
    psycopg2-binary
