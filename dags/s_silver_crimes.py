from airflow import DAG
from airflow.sdk import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

import pendulum


@task
def create_silver_table():

    hook = PostgresHook(postgres_conn_id="DATA_DB")

    hook.run("""
    CREATE TABLE IF NOT EXISTS chicago_crimes_silver (

        id BIGINT PRIMARY KEY,
        case_number TEXT,
        crime_date TIMESTAMP,
        block TEXT,
        iucr TEXT,
        primary_type TEXT,
        description TEXT,

        arrest BOOLEAN,
        domestic BOOLEAN,

        beat INTEGER,
        district INTEGER,
        ward INTEGER,
        community_area INTEGER,
        year INTEGER,

        fbi_code TEXT,

        latitude DOUBLE PRECISION,
        longitude DOUBLE PRECISION,
        x_coordinate INTEGER,
        y_coordinate INTEGER,

        location_description TEXT,

        address TEXT,
        city TEXT,
        state TEXT,
        zip TEXT,

        updated_on TIMESTAMP,

        created_at TIMESTAMP DEFAULT NOW()
    )
    """)


@task
def transform_raw_to_silver():

    hook = PostgresHook(postgres_conn_id="DATA_DB")

    hook.run("""
    INSERT INTO chicago_crimes_silver (

        id,
        case_number,
        crime_date,
        block,
        iucr,
        primary_type,
        description,

        arrest,
        domestic,

        beat,
        district,
        ward,
        community_area,
        year,

        fbi_code,

        latitude,
        longitude,
        x_coordinate,
        y_coordinate,

        location_description,

        address,
        city,
        state,
        zip,

        updated_on

    )

    SELECT
        id::BIGINT,
        case_number,
        date::timestamp,
        block,
        iucr,
        primary_type,
        description,

        arrest::boolean,
        domestic::boolean,

        beat::integer,
        district::integer,
        ward::integer,
        community_area::integer,
        year::integer,

        fbi_code,

        latitude::double precision,
        longitude::double precision,
        x_coordinate::integer,
        y_coordinate::integer,

        location_description,

        ((location::jsonb->>'human_address')::jsonb->>'address'),
        ((location::jsonb->>'human_address')::jsonb->>'city'),
        ((location::jsonb->>'human_address')::jsonb->>'state'),
        ((location::jsonb->>'human_address')::jsonb->>'zip'),

        updated_on::timestamp

    FROM chicago_crimes

    WHERE location IS NOT NULL
    AND latitude IS NOT NULL
    AND longitude IS NOT NULL

    ORDER BY id
    LIMIT 50
    """)


with DAG(
    dag_id="s_cleaned_crimes",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["silver", "crimes", "transform"],
) as dag:

    create_table = create_silver_table()

    transform_data = transform_raw_to_silver()

    trigger_quality_check = TriggerDagRunOperator(
        task_id="trigger_silver_quality_checks",
        trigger_dag_id="s_soda_check",
        wait_for_completion=True
    )

    create_table >> transform_data