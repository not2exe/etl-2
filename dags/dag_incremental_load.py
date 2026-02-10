from datetime import datetime

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


POSTGRES_CONN_ID = "postgres_default"
INCREMENTAL_DAYS = 3


with DAG(
    dag_id='incremental_load',
    start_date=datetime(2026, 2, 1),
    schedule='@daily',
    catchup=False,
    tags=['incremental', 'temperature'],
    description='Инкрементальная загрузка данных за последние 3 дня из temperature_cleaned в аналитические таблицы',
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

    incremental_load_hottest = SQLExecuteQueryOperator(
        task_id='incremental_load_hottest',
        conn_id=POSTGRES_CONN_ID,
        sql=f"""
            DELETE FROM hottest_days
            WHERE noted_date >= (
                SELECT MAX(noted_date) - INTERVAL '{INCREMENTAL_DAYS} days'
                FROM temperature_cleaned
            );

            INSERT INTO hottest_days (noted_date, avg_temp)
            SELECT noted_date, AVG(temp)
            FROM temperature_cleaned
            WHERE noted_date >= (
                SELECT MAX(noted_date) - INTERVAL '{INCREMENTAL_DAYS} days'
                FROM temperature_cleaned
            )
            GROUP BY noted_date
            ORDER BY AVG(temp) DESC
            LIMIT 5;
        """,
    )

    incremental_load_coldest = SQLExecuteQueryOperator(
        task_id='incremental_load_coldest',
        conn_id=POSTGRES_CONN_ID,
        sql=f"""
            DELETE FROM coldest_days
            WHERE noted_date >= (
                SELECT MAX(noted_date) - INTERVAL '{INCREMENTAL_DAYS} days'
                FROM temperature_cleaned
            );

            INSERT INTO coldest_days (noted_date, avg_temp)
            SELECT noted_date, AVG(temp)
            FROM temperature_cleaned
            WHERE noted_date >= (
                SELECT MAX(noted_date) - INTERVAL '{INCREMENTAL_DAYS} days'
                FROM temperature_cleaned
            )
            GROUP BY noted_date
            ORDER BY AVG(temp) ASC
            LIMIT 5;
        """,
    )

    ensure_target_tables >> [incremental_load_hottest, incremental_load_coldest]
