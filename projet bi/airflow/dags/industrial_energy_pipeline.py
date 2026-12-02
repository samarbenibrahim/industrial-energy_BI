"""DAG Airflow : chaque exécution traite 1 jour du dataset (rejeu de l'historique 2024-12-31 -> 2025-12-31).

extract_load ─┐
              ├─> kafka_to_s3 -> s3_to_raw -> dbt_build (CLEANED + BUSINESS READY + tests)
debezium ─────┘
"""
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

PIPELINE = "cd /opt/project && python -m pipeline."
CONNECTOR = "/opt/project/docker/debezium/postgres-connector.json"

with DAG("industrial_energy_pipeline", start_date=datetime(2024, 12, 31), end_date=datetime(2025, 12, 31),
         schedule="@daily", catchup=True, max_active_runs=1) as dag:

    # 1) Parquet du jour -> PostgreSQL (chaque INSERT/UPDATE est écrit dans le WAL)
    extract_load = BashOperator(task_id="extract_load",
                                bash_command=PIPELINE + "extract_load {{ ds }} {{ data_interval_end | ds }}")

    # 2) Déclarer (ou mettre à jour) le connecteur Debezium qui lit le WAL
    debezium = BashOperator(task_id="register_debezium",
                            bash_command=f"curl -sf -X PUT -H 'Content-Type: application/json' --data @{CONNECTOR} "
                                         "http://connect:8083/connectors/energy-postgres-cdc/config")

    # 3) Événements CDC de Kafka -> fichiers JSON dans S3 (MinIO)
    kafka_to_s3 = BashOperator(task_id="kafka_to_s3", bash_command=PIPELINE + "to_s3")

    # 4) Fichiers S3 -> couche RAW de l'entrepôt (Snowflake ou DuckDB selon WAREHOUSE_TARGET)
    s3_to_raw = BashOperator(task_id="s3_to_raw", bash_command=PIPELINE + "to_warehouse")

    # 5) dbt : RAW -> CLEANED -> BUSINESS READY, puis tests de qualité
    dbt_build = BashOperator(task_id="dbt_build",
                             bash_command="cd /opt/project/dbt/industrial_energy && "
                                          "dbt build --profiles-dir . --target ${DBT_TARGET:-snowflake}")

    [extract_load, debezium] >> kafka_to_s3 >> s3_to_raw >> dbt_build
