"""Phase 6 - test de bout en bout sur 2 jours de données réelles, dans un dossier temporaire :
Parquet -> PostgreSQL (vrai serveur) -> lac -> RAW DuckDB -> dbt -> contrôles. Puis test du dédoublonnage CDC."""
import json
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path

import duckdb
import pgserver
import psycopg2
import pytest

from pipeline import to_s3, to_warehouse
from pipeline.checks import run_checks
from pipeline.config import DBT_DIR
from pipeline.extract_load import extract, load

START, END = "2025-10-25", "2025-10-27"            # inclut le passage à l'heure d'hiver (26/10)


def dbt(args, db):
    """Lance dbt sur la base DuckDB du test (dossiers target/logs temporaires)."""
    cmd = [str(Path(sys.executable).with_name("dbt")), *args, "--profiles-dir", ".", "--target", "duckdb",
           "--target-path", str(Path(db).parent / "target"), "--log-path", str(Path(db).parent / "logs")]
    return subprocess.run(cmd, cwd=DBT_DIR, env={**os.environ, "DUCKDB_PATH": db}, capture_output=True, text=True)


@pytest.fixture(scope="module")
def run(tmp_path_factory):
    """Exécute tout le pipeline une fois pour les tests de ce fichier."""
    tmp = tmp_path_factory.mktemp("pipeline")
    mp = pytest.MonkeyPatch()
    mp.setattr(to_s3, "LAKE_DIR", tmp / "lake")              # lac S3 dans le dossier temporaire
    mp.setattr(to_warehouse, "LAKE_DIR", tmp / "lake")
    dsn = pgserver.get_server(tmp / "pg").get_uri()          # vrai PostgreSQL, base vide
    db = str(tmp / "wh.duckdb")
    first = load(START, END, dsn)
    second = load(START, END, dsn)                            # rejouer la même période
    to_s3.postgres_to_s3(datetime(2000, 1, 1), dsn)       # exporte tout
    to_warehouse.load_duckdb(db)
    build = dbt(["build"], db)
    yield {"dsn": dsn, "db": db, "first": first, "second": second, "build": build, "tmp": tmp}
    mp.undo()


def test_extract_of_an_empty_period():
    # Une période hors du dataset donne un résultat vide (et pas une erreur)
    assert len(extract("2030-01-01", "2030-01-02")) == 0


def test_load_is_idempotent(run):
    # 1er chargement : tout est inséré ; 2e chargement identique : rien ne change (donc aucun événement CDC)
    assert run["first"]["energy_measurements"] == 28032
    assert run["second"] == {"assets": 0, "meter_quality_log": 0, "energy_measurements": 0}


def test_dbt_build_and_layer_checks_pass(run):
    # dbt construit CLEANED et BUSINESS READY sans erreur, puis toutes les couches concordent
    assert run["build"].returncode == 0, run["build"].stdout[-3000:]
    assert run_checks(START, END, run["dsn"], run["db"], report=run["tmp"] / "checks.json")


def test_cleaned_applies_cdc_update_delete_and_duplicates(run):
    # On simule 3 événements Debezium dans RAW : une mise à jour, une suppression et un doublon
    con = duckdb.connect(run["db"])
    first = "SELECT record FROM raw.energy_measurements WHERE (record->>'phase') = 'ALL' AND (record->>'asset_id') = ? LIMIT 1"
    base = json.loads(con.execute(first, ["mi_a"]).fetchone()[0])
    other = json.loads(con.execute(first, ["p_k"]).fetchone()[0])
    upd = {**base, "energy_kwh_15m": 999.0, "__op": "u", "__lsn": 200}                 # mise à jour
    dele = {**other, "__op": "d", "__deleted": "true", "__lsn": 300}                   # suppression
    for rec in (upd, upd, dele):                                                       # upd 2 fois = doublon
        con.execute("INSERT INTO raw.energy_measurements VALUES (?, 'test', now())", [json.dumps(rec)])
    con.close()
    assert dbt(["run", "--select", "cln_energy_measurements"], run["db"]).returncode == 0
    con = duckdb.connect(run["db"], read_only=True)
    key = "asset_id = ? AND phase = ? AND window_start_utc = cast(replace(left(?, 19), 'T', ' ') AS timestamp)"
    energy = con.execute(f"SELECT energy_kwh_15m FROM cleaned.cln_energy_measurements WHERE {key}",
                         [base["asset_id"], base["phase"], base["window_start_utc"]]).fetchall()
    deleted = con.execute(f"SELECT count(*) FROM cleaned.cln_energy_measurements WHERE {key}",
                          [other["asset_id"], other["phase"], other["window_start_utc"]]).fetchone()[0]
    assert energy == [(999.0,)]                    # 1 seule ligne, avec la dernière valeur
    assert deleted == 0                            # la ligne supprimée dans la source a disparu
