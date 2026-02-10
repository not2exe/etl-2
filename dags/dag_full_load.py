from datetime import datetime

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


POSTGRES_CONN_ID = "postgres_default"


with DAG(
    dag_id='full_historical_load',
    start_date=datetime(2026, 2, 1),
    schedule=None,
    catchup=False,
    tags=['full-load', 'temperature'],
    description='Полная загрузка всех исторических данных из temperature_cleaned в аналитические таблицы',
) as dag:

    ensure_target_tables = SQLExecuteQueryOperator(
        task_id='ensure_target_tables',
        conn_id=POSTGRES_CONN_ID,
        sql="""
            CREATE TABLE IF NOT EXISTS hottest_days (
                id SERIAL PRIMARY KEY,
                noted_date DATE NOT NULL,
                avg_temp NUMERIC(10, 2) NOT NULL
            );

            CREATE TABLE IF NOT EXISTS coldest_days (
                id SERIAL PRIMARY KEY,
                noted_date DATE NOT NULL,
                avg_temp NUMERIC(10, 2) NOT NULL
            );
        """,
    )

    full_load_hottest = SQLExecuteQueryOperator(
        task_id='full_load_hottest',
        conn_id=POSTGRES_CONN_ID,
        sql="""
            TRUNCATE TABLE hottest_days;

            INSERT INTO hottest_days (noted_date, avg_temp)
            SELECT noted_date, AVG(temp)
            FROM temperature_cleaned
            GROUP BY noted_date
            ORDER BY AVG(temp) DESC
            LIMIT 5;
        """,
    )

    full_load_coldest = SQLExecuteQueryOperator(
        task_id='full_load_coldest',
        conn_id=POSTGRES_CONN_ID,
        sql="""
            TRUNCATE TABLE coldest_days;

            INSERT INTO coldest_days (noted_date, avg_temp)
            SELECT noted_date, AVG(temp)
            FROM temperature_cleaned
            GROUP BY noted_date
            ORDER BY AVG(temp) ASC
            LIMIT 5;
        """,
    )

    ensure_target_tables >> [full_load_hottest, full_load_coldest]
