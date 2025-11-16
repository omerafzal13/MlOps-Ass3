from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import pandas as pd
import psycopg2
import subprocess
import os

API_URL = "https://api.nasa.gov/planetary/apod?api_key=DEMO_KEY"
CSV_PATH = "/opt/airflow/data/apod_data.csv"


def extract_data():
    r = requests.get(API_URL)
    r.raise_for_status()
    data = r.json()
    pd.DataFrame([data]).to_json("/opt/airflow/data/raw.json", orient="records")


def transform_data():
    df = pd.read_json("/opt/airflow/data/raw.json")
    cleaned = df[["date", "title", "url", "explanation"]]
    cleaned.to_csv(CSV_PATH, index=False)


def load_to_postgres():
    conn = psycopg2.connect(
        dbname="airflow",
        user="airflow",
        password="airflow",
        host="postgres",
        port="5432"
    )
    cur = conn.cursor()

    df = pd.read_csv(CSV_PATH)

    for _, row in df.iterrows():
        cur.execute(
            """
            INSERT INTO apod_data (apod_date, title, url, explanation)
            VALUES (%s, %s, %s, %s)
            """,
            (row["date"], row["title"], row["url"], row["explanation"])
        )

    conn.commit()
    cur.close()
    conn.close()


def dvc_track():
    subprocess.run(["dvc", "add", CSV_PATH], check=True)


def git_commit():
    subprocess.run(["git", "add", "."], check=True)
    subprocess.run(["git", "commit", "-m", "Updated APOD dataset"], check=True)


default_args = {
    "start_date": datetime(2024, 1, 1)
}

with DAG(
    dag_id="apod_data_pipeline",
    schedule_interval="@daily",
    default_args=default_args,
    catchup=False
):

    extract = PythonOperator(
        task_id="extract",
        python_callable=extract_data
    )

    transform = PythonOperator(
        task_id="transform",
        python_callable=transform_data
    )

    load = PythonOperator(
        task_id="load_postgres",
        python_callable=load_to_postgres
    )

    dvc = PythonOperator(
        task_id="dvc_track",
        python_callable=dvc_track
    )

    git = PythonOperator(
        task_id="git_commit",
        python_callable=git_commit
    )

    extract >> transform >> load >> dvc >> git
