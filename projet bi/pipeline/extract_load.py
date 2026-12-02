"""Étape 1 : extraire les Parquet d'une période, les vérifier, puis les charger dans PostgreSQL.

Usage : python -m pipeline.extract_load 2025-06-01 2025-07-01
"""
import io
import sys

import pandas as pd
import psycopg2
import pyarrow as pa
import pyarrow.dataset as ds

from pipeline.config import COLUMNS, METADATA_DIR, PARQUET_DIR, POSTGRES_DSN, ROOT


def extract(start, end, only_all=False):
    """Lit les mesures de [start, end[ (partitions dt_utc) et renvoie un DataFrame vérifié.
    only_all=True : seulement la phase ALL (utilisé pour recalculer les KPI dans checks.py)."""
    # Lecture Parquet : seulement les partitions de la période et les colonnes utiles
    partitions = ds.partitioning(pa.schema([("asset_id", pa.string()), ("dt_utc", pa.string())]), flavor="hive")
    dataset = ds.dataset(PARQUET_DIR, format="parquet", partitioning=partitions)
    period = (ds.field("dt_utc") >= str(start)) & (ds.field("dt_utc") < str(end))
    if only_all:
        period = period & (ds.field("Phase") == "ALL")
    df = dataset.to_table(columns=list(COLUMNS), filter=period).to_pandas().rename(columns=COLUMNS)

    # Mise au format SQL : heure UTC explicite, date locale en texte AAAA-MM-JJ
    df["window_start_utc"] = df["window_start_utc"].dt.tz_localize("UTC")
    df["date_local"] = df["date_local"].astype(str)

    # Contrôles bloquants : on arrête tout si les données sont incohérentes
    if df.duplicated(["asset_id", "phase", "window_start_utc"]).any():
        raise ValueError("doublons sur la clé (asset_id, phase, window_start_utc)")
    if not df["phase"].isin(["L1", "L2", "L3", "ALL"]).all():
        raise ValueError("phase inconnue")
    if (df["energy_kwh_15m"] < 0).any():
        raise ValueError("énergie négative")
    return df


def upsert(cur, table, df, key):
    """Insère les nouvelles lignes et met à jour seulement celles qui ont changé (rejouable sans doublon)."""
    cols = ", ".join(df.columns)
    # 1) copie rapide du DataFrame dans une table temporaire (COPY)
    cur.execute(f"CREATE TEMP TABLE tmp_{table} (LIKE {table} INCLUDING DEFAULTS) ON COMMIT DROP")
    csv = io.StringIO(df.to_csv(index=False, header=False))
    cur.copy_expert(f"COPY tmp_{table} ({cols}) FROM STDIN WITH CSV", csv)
    # 2) fusion dans la vraie table : une ligne identique n'est pas réécrite (donc pas d'événement CDC inutile)
    others = [c for c in df.columns if c not in key]
    cur.execute(f"""
        INSERT INTO {table} ({cols}) SELECT {cols} FROM tmp_{table}
        ON CONFLICT ({", ".join(key)}) DO UPDATE
        SET {", ".join(f"{c} = EXCLUDED.{c}" for c in others)}, updated_at = now()
        WHERE ({", ".join(f"{table}.{c}" for c in others)}) IS DISTINCT FROM ({", ".join(f"EXCLUDED.{c}" for c in others)})
    """)
    return cur.rowcount                                   # lignes insérées + modifiées


def load(start, end, dsn=POSTGRES_DSN):
    """Extrait la période puis charge les 3 tables dans PostgreSQL (une seule transaction)."""
    measures = extract(start, end)
    assets = pd.read_csv(METADATA_DIR / "AssetList.csv", encoding="utf-8-sig")
    issues = pd.read_csv(METADATA_DIR / "meter_data_quality_log.csv", encoding="utf-8-sig")
    conn = psycopg2.connect(dsn)
    with conn, conn.cursor() as cur:                       # commit automatique à la fin du bloc
        cur.execute((ROOT / "sql/postgres/init.sql").read_text(encoding="utf-8"))   # crée les tables si besoin
        changed = {
            "assets": upsert(cur, "assets", assets, ["asset_id"]),
            "meter_quality_log": upsert(cur, "meter_quality_log", issues,
                                        ["asset_id", "issue_type", "issue_detail", "issue_start"]),
            "energy_measurements": upsert(cur, "energy_measurements", measures,
                                          ["asset_id", "phase", "window_start_utc"]),
        }
    conn.close()
    print(f"[extract_load] {start} -> {end} : {len(measures)} mesures lues, lignes modifiées : {changed}")
    return changed


if __name__ == "__main__":
    load(sys.argv[1], sys.argv[2])
