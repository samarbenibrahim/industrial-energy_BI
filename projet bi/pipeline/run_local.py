"""Exécution locale complète SANS Docker (ce que fait le DAG Airflow, mais sur un seul PC).

PostgreSQL réel (embarqué par pgserver) -> REPLI postgres_to_s3 (Kafka/Debezium absents) -> data/lake
-> RAW DuckDB (à la place de Snowflake) -> dbt build -> contrôles de la phase 6.
Usage : python -m pipeline.run_local                        (tout le dataset, ~20 min)
        python -m pipeline.run_local 2025-06-01 2025-06-08  (une période)
"""
import os
import shutil
import subprocess
import sys
from datetime import date
from pathlib import Path

import pgserver
import psycopg2

from pipeline.checks import run_checks
from pipeline.config import DBT_DIR, DUCKDB_PATH, LAKE_DIR, REPORTS_DIR, ROOT
from pipeline.extract_load import load
from pipeline.to_s3 import postgres_to_s3
from pipeline.to_warehouse import load_duckdb


def months(start, end):
    """Découpe [start, end[ en mois : on rejoue le dataset mois par mois (peu de mémoire)."""
    while start < end:
        nxt = date(start.year + start.month // 12, start.month % 12 + 1, 1)
        yield start, min(nxt, end)
        start = nxt


def main(start=date(2024, 12, 1), end=date(2026, 1, 1)):
    # 0) repartir de zéro : base locale, lac et entrepôt
    for path in (ROOT / "data/local_postgres", LAKE_DIR):
        shutil.rmtree(path, ignore_errors=True)
    Path(DUCKDB_PATH).unlink(missing_ok=True)

    # 1) démarrer un vrai PostgreSQL local (pas besoin de Docker)
    dsn = pgserver.get_server(ROOT / "data/local_postgres").get_uri()

    # 2) mois par mois : Parquet -> PostgreSQL -> fichiers JSON dans le lac
    for lo, hi in months(start, end):
        with psycopg2.connect(dsn) as conn, conn.cursor() as cur:
            cur.execute("SELECT clock_timestamp()")       # heure AVANT le chargement
            since = cur.fetchone()[0]
        load(lo, hi, dsn)
        print("[run_local] Kafka/Debezium absents : REPLI postgres_to_s3 (ce n'est pas du CDC)")
        postgres_to_s3(since, dsn)                        # exporte seulement ce qui vient de changer

    # 3) lac -> RAW, puis dbt construit CLEANED et BUSINESS READY et lance ses tests
    load_duckdb()
    dbt = Path(sys.executable).with_name("dbt")           # dbt installé dans le même environnement Python
    out = subprocess.run([str(dbt), "build", "--profiles-dir", ".", "--target", "duckdb"], cwd=DBT_DIR,
                         env={**os.environ, "DUCKDB_PATH": str(DUCKDB_PATH)}, capture_output=True, text=True)
    (REPORTS_DIR / "phase3").mkdir(parents=True, exist_ok=True)
    (REPORTS_DIR / "phase3/dbt_build.log").write_text(out.stdout, encoding="utf-8")
    print(out.stdout.strip().splitlines()[-1])           # ligne "Done. PASS=... ERROR=..."

    # 4) contrôles de cohérence entre couches + recalcul des KPI
    ok = run_checks(start, end, dsn) and out.returncode == 0
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main(*[date.fromisoformat(a) for a in sys.argv[1:3]])
