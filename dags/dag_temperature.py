from datetime import datetime

import pandas as pd
import requests
from io import StringIO
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


POSTGRES_CONN_ID = "postgres_default"
CSV_URL = "https://raw.githubusercontent.com/sushant1827/Temperature-Forecasting-using-IoT-Data/main/IOT-temp.csv"


def load_and_transform():
    response = requests.get(CSV_URL)
    response.raise_for_status()

    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = hook.get_conn()
    cursor = conn.cursor()

    chunks = pd.read_csv(StringIO(response.text), chunksize=5000)
    all_data = []

    for chunk in chunks:
        filtered = chunk[chunk['out/in'] == 'In'].copy()
        all_data.append(filtered)

    df = pd.concat(all_data, ignore_index=True)

    p5 = df['temp'].quantile(0.05)
    p95 = df['temp'].quantile(0.95)
    df = df[(df['temp'] >= p5) & (df['temp'] <= p95)].copy()

    df['noted_date'] = pd.to_datetime(df['noted_date'], format='%d-%m-%Y %H:%M')
    df['noted_date'] = df['noted_date'].dt.strftime('%Y-%m-%d')

    for _, row in df.iterrows():
        cursor.execute(
            "INSERT INTO temperature_cleaned (room_id, noted_date, temp) VALUES (%s, %s::date, %s)",
            (row['room_id/id'], row['noted_date'], row['temp'])
        )

    conn.commit()
    cursor.close()
    conn.close()


def calc_hottest_coldest():
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    conn = hook.get_conn()
    cursor = conn.cursor()

    cursor.execute("""
        INSERT INTO hottest_days (noted_date, avg_temp)
        SELECT noted_date, AVG(temp)
        FROM temperature_cleaned
        GROUP BY noted_date
        ORDER BY AVG(temp) DESC
        LIMIT 5
    """)

    cursor.execute("""
        INSERT INTO coldest_days (noted_date, avg_temp)
        SELECT noted_date, AVG(temp)
        FROM temperature_cleaned
        GROUP BY noted_date
        ORDER BY AVG(temp) ASC
        LIMIT 5
    """)

    conn.commit()
    cursor.close()
    conn.close()


with DAG(
    dag_id='load_temperature_iot',
    start_date=datetime(2026, 2, 1),
    schedule=None,
    catchup=False,
) as dag:

    create_tables = SQLExecuteQueryOperator(
        task_id='create_tables',
        conn_id=POSTGRES_CONN_ID,
        sql="""
            DROP TABLE IF EXISTS temperature_cleaned CASCADE;
            DROP TABLE IF EXISTS hottest_days CASCADE;
            DROP TABLE IF EXISTS coldest_days CASCADE;

            CREATE TABLE temperature_cleaned (
                id SERIAL PRIMARY KEY,
                room_id VARCHAR(100) NOT NULL,
                noted_date DATE NOT NULL,
                temp NUMERIC(10, 2) NOT NULL
            );

            CREATE TABLE hottest_days (
                id SERIAL PRIMARY KEY,
                noted_date DATE NOT NULL,
                avg_temp NUMERIC(10, 2) NOT NULL
            );

            CREATE TABLE coldest_days (
                id SERIAL PRIMARY KEY,
                noted_date DATE NOT NULL,
                avg_temp NUMERIC(10, 2) NOT NULL
            );
        """,
    )

    load_transform = PythonOperator(
        task_id='load_and_transform',
        python_callable=load_and_transform,
    )

    calc_results = PythonOperator(
        task_id='calc_hottest_coldest',
        python_callable=calc_hottest_coldest,
    )

    create_tables >> load_transform >> calc_results
