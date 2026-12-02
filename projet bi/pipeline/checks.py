"""Phase 6 : vérifier que les données sont identiques d'une couche à l'autre, et recalculer les KPI sans dbt.

Source Parquet -> PostgreSQL -> fichiers S3 -> RAW -> CLEANED -> BUSINESS READY (DuckDB local).
Résultat : reports/phase6/checks.json.   Usage : python -m pipeline.checks 2024-12-01 2026-01-01
"""
import json
import sys

import duckdb
import numpy as np
import pandas as pd
import psycopg2

from pipeline.config import DUCKDB_PATH, METADATA_DIR, PARQUET_DIR, POSTGRES_DSN, REPORTS_DIR, TABLES
from pipeline.extract_load import extract
from pipeline.to_warehouse import list_files

KPIS = ["energy_kwh", "avg_demand_kw", "peak_demand_kw", "load_factor_pct", "baseload_kw",
        "night_share_pct", "weekend_share_pct", "reliable_pct", "logged_issue_pct"]


def recompute_kpis(start, end):
    """Recalcule K01-K09 en pandas directement depuis les Parquet (méthode indépendante de dbt)."""
    df = extract(start, end, only_all=True)
    df["month_utc"] = df["window_start_utc"].dt.strftime("%Y-%m-01")
    # Défauts documentés : marquer les fenêtres comprises dans une période du journal qualité
    df["issue"] = False
    for _, q in pd.read_csv(METADATA_DIR / "meter_data_quality_log.csv").iterrows():
        start_q = pd.to_datetime(q.issue_start, format="%d/%m/%Y %H:%M").tz_localize("UTC")
        end_q = (pd.to_datetime(q.issue_end, format="%d/%m/%Y %H:%M").tz_localize("UTC")
                 if pd.notna(q.issue_end) else pd.Timestamp("2026-01-01", tz="UTC"))
        df.loc[(df.asset_id == q.asset_id) & (df.window_start_utc >= start_q) & (df.window_start_utc < end_q), "issue"] = True
    # Colonnes intermédiaires : puissance des fenêtres fiables, énergie de nuit / de week-end
    df["d_rel"] = df.demand_kw.where(df.is_reliable_window == 1)
    df["e_night"] = df.energy_kwh_15m.where((df.hour_local >= 22) | (df.hour_local < 6), 0)
    df["e_weekend"] = df.energy_kwh_15m.where(pd.to_datetime(df.date_local).dt.dayofweek >= 5, 0)
    # Agrégation par équipement et par mois
    g = df.groupby(["asset_id", "month_utc"])
    k = pd.DataFrame({
        "energy_kwh": g.energy_kwh_15m.sum(), "avg_demand_kw": g.d_rel.mean(), "peak_demand_kw": g.d_rel.max(),
        "baseload_kw": g.d_rel.quantile(0.05),
        "night_share_pct": 100 * g.e_night.sum() / g.energy_kwh_15m.sum(),
        "weekend_share_pct": 100 * g.e_weekend.sum() / g.energy_kwh_15m.sum(),
        "reliable_pct": 100 * g.is_reliable_window.mean(), "logged_issue_pct": 100 * g.issue.mean()})
    k["load_factor_pct"] = 100 * k.avg_demand_kw / k.peak_demand_kw
    return k.replace([np.inf, -np.inf], np.nan).reset_index()


def run_checks(start, end, dsn=POSTGRES_DSN, duckdb_path=DUCKDB_PATH, report=REPORTS_DIR / "phase6/checks.json"):
    results = []

    def check(name, expected, actual):                   # enregistre un contrôle (tolérance d'arrondi)
        ok = bool(np.isclose(expected, actual, rtol=1e-9, atol=1e-6))
        results.append({"check": name, "expected": expected, "actual": actual, "ok": ok})

    # 1) Référence : fichiers Parquet d'origine sur la période
    src = duckdb.sql(f"""SELECT count(*), sum(CASE WHEN Phase = 'ALL' THEN Energy_kWh_15m END)
                         FROM read_parquet('{PARQUET_DIR.as_posix()}/*/*/*.parquet', hive_partitioning = true)
                         WHERE dt_utc >= '{start}' AND dt_utc < '{end}'""").fetchone()
    # 2) PostgreSQL
    with psycopg2.connect(dsn) as pg, pg.cursor() as cur:
        cur.execute("SELECT count(*), sum(CASE WHEN phase = 'ALL' THEN energy_kwh_15m END) FROM energy_measurements")
        pg_rows, pg_kwh = cur.fetchone()
        cur.execute("SELECT count(*) FROM assets")
        pg_assets = cur.fetchone()[0]
    check("source_vs_postgres_rows", src[0], pg_rows)
    check("source_vs_postgres_energy_all_kwh", src[1], pg_kwh)

    # 3) Entrepôt : fichiers S3 -> RAW -> CLEANED -> BUSINESS READY
    wh = duckdb.connect(duckdb_path, read_only=True)
    one = lambda sql: wh.execute(sql).fetchone()[0]     # noqa: E731  (petite aide : 1 valeur)
    for t in TABLES:
        lines = one(f"SELECT count(*) FROM read_json_objects({list_files(t)})")
        check(f"s3_vs_raw_records_{t}", lines, one(f"SELECT count(*) FROM raw.{t}"))
    check("postgres_vs_cleaned_rows", pg_rows, one("SELECT count(*) FROM cleaned.cln_energy_measurements"))
    check("postgres_vs_cleaned_assets", pg_assets, one("SELECT count(*) FROM cleaned.cln_assets"))
    check("postgres_vs_cleaned_energy_all_kwh", pg_kwh,
          one("SELECT sum(energy_kwh_15m) FROM cleaned.cln_energy_measurements WHERE phase = 'ALL'"))
    check("cleaned_vs_fact_energy_kwh", pg_kwh, one("SELECT sum(energy_kwh_15m) FROM business_ready.fct_energy_15m"))
    check("site_vs_assets_end_use_kwh", one("SELECT sum(end_use_energy_kwh) FROM business_ready.kpi_site_monthly"),
          one("SELECT sum(energy_kwh) FROM business_ready.kpi_asset_monthly WHERE meter_role = 'end_use_load'"))

    # 4) KPI : recalcul pandas comparé aux tables dbt, valeur par valeur
    dbt_kpi = wh.execute(f"SELECT asset_id, cast(month_utc AS varchar) AS month_utc, {', '.join(KPIS)} "
                         "FROM business_ready.kpi_asset_monthly").df()
    wh.close()
    both = recompute_kpis(start, end).merge(dbt_kpi, on=["asset_id", "month_utc"], suffixes=("_py", "_dbt"))
    check("kpi_rows_compared", len(dbt_kpi), len(both))
    for kpi in KPIS:
        same = np.isclose(both[f"{kpi}_py"], both[f"{kpi}_dbt"], rtol=1e-6, atol=1e-9, equal_nan=True)
        check(f"kpi_{kpi}_values_identical", len(both), int(same.sum()))

    # 5) Rapport
    report.parent.mkdir(parents=True, exist_ok=True)
    report.write_text(json.dumps(results, indent=2, default=float), encoding="utf-8")
    failed = [r for r in results if not r["ok"]]
    print(f"[checks] {len(results)} contrôles, {len(failed)} échec(s)", *failed, sep="\n")
    return not failed


if __name__ == "__main__":
    sys.exit(0 if run_checks(sys.argv[1], sys.argv[2]) else 1)
