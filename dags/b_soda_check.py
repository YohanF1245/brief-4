from airflow import DAG
from airflow.sdk import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
import pendulum

from soda.scan import Scan


@task
def run_soda_scan():

    scan = Scan()
    scan.set_data_source_name("data_db")

    scan.add_configuration_yaml_file("/opt/airflow/dags/soda_config.yml")
    scan.add_sodacl_yaml_file("/opt/airflow/dags/b_checks.yml")

    scan.execute()

    results = scan.get_scan_results()

    hook = PostgresHook(postgres_conn_id="DATA_DB")

    hook.run("""
        CREATE TABLE IF NOT EXISTS soda_results (
            id SERIAL PRIMARY KEY,
            check_name TEXT,
            outcome TEXT,
            executed_at TIMESTAMP DEFAULT NOW()
        )
    """)

    for check in results["checks"]:
        hook.run(
            """
            INSERT INTO soda_results (check_name, outcome)
            VALUES (%s,%s)
            """,
            parameters=(
                check.get("name"),
                check.get("outcome"),
            ),
        )


with DAG(
    dag_id="b_soda_check",
    start_date=pendulum.datetime(2025,1,1,tz="UTC"),
    schedule=None,
    catchup=False,
    tags=["quality","raw","crimes"],
) as dag:

    run_soda_scan()