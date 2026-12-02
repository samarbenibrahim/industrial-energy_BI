"""Étape 3 : S3 -> couche RAW de l'entrepôt (Snowflake en production, DuckDB en local).

Chaque table RAW garde l'événement JSON tel quel : (record, _source_file, _loaded_at).
Le nettoyage (typage, dédoublonnage CDC) est fait ensuite par dbt (couche CLEANED).

Usage : python -m pipeline.to_warehouse          (cible = WAREHOUSE_TARGET dans .env)
"""
import os

from pipeline.config import DUCKDB_PATH, LAKE_DIR, S3_BUCKET, S3_ENDPOINT, TABLES, WAREHOUSE


def list_files(table):
    """Liste les fichiers JSON d'une table dans S3/MinIO ou dans le dossier local data/lake."""
    if not S3_ENDPOINT:
        return [p.as_posix() for p in sorted((LAKE_DIR / S3_BUCKET / "raw" / table).glob("*/*.jsonl.gz"))]
    import boto3
    pages = boto3.client("s3", endpoint_url=S3_ENDPOINT).get_paginator("list_objects_v2")
    return [f"s3://{S3_BUCKET}/{o['Key']}" for p in pages.paginate(Bucket=S3_BUCKET, Prefix=f"raw/{table}/")
            for o in p.get("Contents", [])]


def load_duckdb(path=DUCKDB_PATH):
    """Local : ajoute dans raw.<table> les fichiers pas encore chargés (rejouable sans doublon)."""
    import duckdb
    con = duckdb.connect(path)
    con.execute("CREATE SCHEMA IF NOT EXISTS raw")
    if S3_ENDPOINT:                                   # lecture directe dans MinIO / S3
        con.execute(f"""CREATE SECRET (TYPE s3, KEY_ID '{os.getenv("AWS_ACCESS_KEY_ID")}',
                        SECRET '{os.getenv("AWS_SECRET_ACCESS_KEY")}', URL_STYLE 'path', USE_SSL false,
                        ENDPOINT '{S3_ENDPOINT.split("://")[-1]}')""")
    for table in TABLES:
        con.execute(f"CREATE TABLE IF NOT EXISTS raw.{table} (record JSON, _source_file VARCHAR, _loaded_at TIMESTAMP)")
        done = {r[0] for r in con.execute(f"SELECT DISTINCT _source_file FROM raw.{table}").fetchall()}
        new = [f for f in list_files(table) if f not in done]
        if new:                                       # read_json_objects : 1 ligne JSON -> 1 ligne RAW
            con.execute(f"""INSERT INTO raw.{table}
                            SELECT json, filename, now() FROM read_json_objects(?, filename = true)""", [new])
        print(f"[to_warehouse] raw.{table} : {len(new)} nouveau(x) fichier(s)")
    con.close()


def load_snowflake():
    """Production : COPY INTO depuis le stage S3 (sql/snowflake/warehouse.sql).
    Snowflake retient les fichiers déjà chargés, donc relancer ne crée pas de doublon."""
    import snowflake.connector
    con = snowflake.connector.connect(
        account=os.getenv("SNOWFLAKE_ACCOUNT"), user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"), role=os.getenv("SNOWFLAKE_ROLE"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"), database=os.getenv("SNOWFLAKE_DATABASE", "INDUSTRIAL_ENERGY"))
    for table in TABLES:
        con.cursor().execute(f"""COPY INTO RAW.{table} (record, _source_file, _loaded_at)
                                 FROM (SELECT $1, metadata$filename, current_timestamp() FROM @RAW.LAKE_STAGE/raw/{table}/)
                                 FILE_FORMAT = (TYPE = JSON)""")
    con.close()


if __name__ == "__main__":
    load_snowflake() if WAREHOUSE == "snowflake" else load_duckdb()
