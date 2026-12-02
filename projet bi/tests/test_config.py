"""Phase 6 - tests rapides (sans base de données) : les fichiers de configuration sont cohérents entre eux."""
import ast
import json
import re

import pyarrow.parquet as pq
import yaml

from pipeline.config import COLUMNS, PARQUET_DIR, ROOT, TABLES


def test_dataset_is_complete_and_untouched():
    # Le dataset source doit contenir ses 10 943 fichiers Parquet
    assert len(list(PARQUET_DIR.glob("asset_id=*/dt_utc=*/*.parquet"))) == 10943


def test_kpi_variables_exist_in_dataset():
    # Faisabilité des KPI (phase 2) : toutes les colonnes utilisées existent dans les Parquet
    schema = pq.read_schema(next(PARQUET_DIR.glob("asset_id=*/dt_utc=*/*.parquet")))
    assert set(COLUMNS) <= set(schema.names)


def test_debezium_postgres_and_pipeline_use_the_same_tables():
    # Debezium, la publication PostgreSQL et le pipeline doivent copier les mêmes tables
    connector = json.loads((ROOT / "docker/debezium/postgres-connector.json").read_text())
    debezium_tables = [t.split(".")[1] for t in connector["table.include.list"].split(",")]
    init_sql = (ROOT / "sql/postgres/init.sql").read_text(encoding="utf-8")
    publication = re.search(r"FOR TABLE (.+?);", init_sql).group(1).replace(" ", "").split(",")
    assert sorted(debezium_tables) == sorted(publication) == sorted(TABLES)
    assert connector["database.password"] == "${env:POSTGRES_PASSWORD}"     # aucun mot de passe écrit en clair


def test_docker_compose_has_every_service():
    # Tous les composants de l'architecture sont déclarés, et PostgreSQL est prêt pour le CDC
    services = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))["services"]
    assert {"postgres", "kafka", "connect", "minio", "airflow"} <= set(services)
    assert "wal_level=logical" in services["postgres"]["command"]


def test_airflow_dag_has_the_expected_tasks():
    # Lecture du DAG sans installer Airflow : on récupère les task_id écrits dans le fichier
    tree = ast.parse((ROOT / "airflow/dags/industrial_energy_pipeline.py").read_text(encoding="utf-8"))
    task_ids = {n.value.value for n in ast.walk(tree) if isinstance(n, ast.keyword) and n.arg == "task_id"}
    assert task_ids == {"extract_load", "register_debezium", "kafka_to_s3", "s3_to_raw", "dbt_build"}


def test_snowflake_has_a_raw_table_per_cdc_table():
    # Chaque table copiée par le CDC a sa table RAW dans Snowflake
    sql = (ROOT / "sql/snowflake/warehouse.sql").read_text(encoding="utf-8").upper()
    assert all(f"RAW.{t.upper()}" in sql for t in TABLES)
