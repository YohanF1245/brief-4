from airflow import DAG
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.models import Variable


from datetime import datetime
import requests
import pandas as pd 
import pendulum
import json


@task
def fetch_data():
    CHICAGO_LIMIT = int(Variable.get("CHICAGO_LIMIT"))
    CHICAGO_OFFSET = int(Variable.get("CHICAGO_OFFSET"))
    url = f"https://data.cityofchicago.org/resource/ijzp-q8t2.json?$limit={CHICAGO_LIMIT}&$offset={CHICAGO_OFFSET}"
    response = requests.get(url, timeout=600)
    response.raise_for_status()
    data = response.json()
    return data


@task
def ingest_data(data):
    hook = PostgresHook(postgres_conn_id="DATA_DB")
    engine = hook.get_sqlalchemy_engine()

    df = pd.DataFrame(data)
    
    for col in df.columns:
        if df[col].apply(lambda x: isinstance(x, dict)).any():
            df[col] = df[col].apply(lambda x: json.dumps(x) if isinstance(x, dict) else x)
    df.to_sql(
        "chicago_crimes",
        engine,
        if_exists="append",
        index=False,
        method="multi",
        chunksize=1000
    )
    return len(data)

@task 
def update_offset(data_len):
    if data_len < 20000:
        return "STOP"
    CHICAGO_OFFSET = int(Variable.get("CHICAGO_OFFSET"))
    CHICAGO_LIMIT = int(Variable.get("CHICAGO_LIMIT"))
    CHICAGO_OFFSET += CHICAGO_LIMIT
    Variable.set("CHICAGO_OFFSET", str(CHICAGO_OFFSET))
    return CHICAGO_OFFSET




with Date = pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchupAG(
    dag_id="b_raw_crimes",
    schedule=None,
    start_d=False,
    tags=["raw", "crimes"],
) as dag:
    fetch_data = fetch_data()
    ingest_data = ingest_data(fetch_data)
    update_offset = update_offset(ingest_data)
    trigger_next = TriggerDagRunOperator(
        task_id="trigger_next_batch",
        trigger_dag_id="b_raw_crimes",
    )
    fetch_data >> ingest_data >> update_offset >> trigger_next