"""Phase 1 - Data Understanding : structure, qualité et exploration du dataset (requêtes SQL DuckDB).

Usage : python scripts/phase1_data_understanding.py      (~1 min)
Sorties : reports/phase1/data_profile.md, reports/phase1/tables/*.csv, reports/phase1/figures/*.png
"""
import sys
from pathlib import Path

import duckdb
import matplotlib
import pandas as pd

matplotlib.use("Agg")                                  # dessiner des PNG sans écran
import matplotlib.pyplot as plt  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from pipeline.config import DBT_DIR, METADATA_DIR, PARQUET_DIR, REPORTS_DIR  # noqa: E402

OUT = REPORTS_DIR / "phase1"
(OUT / "tables").mkdir(parents=True, exist_ok=True)
(OUT / "figures").mkdir(parents=True, exist_ok=True)

# --- 1) Vue SQL sur les 10 943 fichiers Parquet + référentiels ---
con = duckdb.connect()
con.execute(f"CREATE VIEW m AS SELECT * FROM read_parquet('{PARQUET_DIR.as_posix()}/*/*/*.parquet', hive_partitioning = true)")
con.execute(f"CREATE VIEW assets AS SELECT * FROM read_csv('{(METADATA_DIR / 'AssetList.csv').as_posix()}')")
con.execute(f"CREATE VIEW roles AS SELECT * FROM read_csv('{(DBT_DIR / 'seeds/asset_type_classification.csv').as_posix()}')")
sql = lambda q: con.execute(q).df()                    # noqa: E731  (requête -> tableau pandas)
one = lambda q: con.execute(q).fetchone()[0]           # noqa: E731  (requête -> 1 valeur)

# --- 2) Structure ---
structure = sql("DESCRIBE SELECT * FROM m")[["column_name", "column_type"]]
facts = {
    "Fichiers Parquet": len(list(PARQUET_DIR.glob("*/*/*.parquet"))),
    "Lignes": one("SELECT count(*) FROM m"),
    "Équipements": one("SELECT count(DISTINCT AssetId) FROM m"),
    "Première fenêtre (UTC)": one("SELECT min(window_start_utc) FROM m"),
    "Dernière fenêtre (UTC)": one("SELECT max(window_start_utc) FROM m"),
}

# --- 3) Qualité : chaque contrôle compte les lignes en erreur (0 attendu) ---
checks = {
    "Doublons sur (AssetId, Phase, window_start_utc)":
        "SELECT count(*) - count(DISTINCT (AssetId, Phase, window_start_utc)) FROM m",
    "Phase hors {L1, L2, L3, ALL}": "SELECT count(*) FROM m WHERE Phase NOT IN ('L1', 'L2', 'L3', 'ALL')",
    "Énergie négative": "SELECT count(*) FROM m WHERE Energy_kWh_15m < 0",
    "Demand_kW différent de 4 × Energy": "SELECT count(*) FROM m WHERE abs(Demand_kW - 4 * Energy_kWh_15m) > 1e-6",
    "Secondes observées hors [0, 900]": "SELECT count(*) FROM m WHERE SecondsObserved NOT BETWEEN 0 AND 900",
    "IsReliableWindow différent de (SecondsReliable >= 720)":
        "SELECT count(*) FROM m WHERE IsReliableWindow <> (SecondsReliable >= 720)::int",
    "AvgPower NULL alors que SecondsReliable > 0": "SELECT count(*) FROM m WHERE AvgPower_kW_15m IS NULL AND SecondsReliable > 0",
    "Équipement absent de AssetList": "SELECT count(*) FROM m WHERE AssetId NOT IN (SELECT asset_id FROM assets)",
    "Fenêtres où ALL ≠ L1 + L2 + L3 (énergie)": """
        SELECT count(*) FROM (SELECT AssetId, window_start_utc,
               sum(CASE WHEN Phase = 'ALL' THEN Energy_kWh_15m ELSE -Energy_kWh_15m END) AS diff
               FROM m GROUP BY ALL) WHERE abs(diff) > 1e-6""",
}
quality = pd.DataFrame({"contrôle": list(checks), "lignes en erreur": [one(q) for q in checks.values()]})
missing = sql("SELECT " + ", ".join(f"count(*) - count({c}) AS {c}" for c in structure.column_name) + " FROM m").T

# --- 4) Incohérences métier et valeurs aberrantes (par équipement, phase ALL) ---
by_asset = sql("""
    SELECT AssetId,
           count(*)                                                AS windows_all,
           round(100 * avg(IsReliableWindow), 2)                   AS reliable_pct,
           sum(Energy_kWh_15m)                                     AS energy_kwh,
           (SELECT count(*) FROM m l3 WHERE l3.AssetId = a.AssetId AND l3.Phase = 'L3') AS l3_windows
    FROM m a WHERE Phase = 'ALL' GROUP BY AssetId ORDER BY reliable_pct""")
outliers = sql("""                                         -- règle de Tukey extrême : D > Q3 + 3 × IQR
    WITH q AS (SELECT AssetId, quantile_cont(Demand_kW, 0.25) q1, quantile_cont(Demand_kW, 0.75) q3
               FROM m WHERE Phase = 'ALL' GROUP BY AssetId)
    SELECT m.AssetId, count(*) AS extreme_windows FROM m JOIN q USING (AssetId)
    WHERE Phase = 'ALL' AND Demand_kW > q3 + 3 * (q3 - q1) GROUP BY m.AssetId ORDER BY 2 DESC""")

# --- 5) Exploration (EDA) ---
energy_all = one("SELECT sum(Energy_kWh_15m) FROM m WHERE Phase = 'ALL'")
energy_rows = one("SELECT sum(Energy_kWh_15m) FROM m")
by_role = sql("""SELECT r.meter_role, count(DISTINCT m.AssetId) AS assets, round(sum(Energy_kWh_15m), 3) AS energy_kwh
                 FROM m JOIN assets a ON a.asset_id = m.AssetId JOIN roles r USING (asset_type)
                 WHERE Phase = 'ALL' GROUP BY 1 ORDER BY 3 DESC""")
monthly = sql("""SELECT date_trunc('month', window_start_utc) AS month, sum(Energy_kWh_15m) AS energy_kwh,
                        count(DISTINCT AssetId) AS active_assets
                 FROM m JOIN assets a ON a.asset_id = m.AssetId JOIN roles r USING (asset_type)
                 WHERE Phase = 'ALL' AND r.meter_role = 'end_use_load' GROUP BY 1 ORDER BY 1""")
hourly = sql("""SELECT HourLocal AS hour, isodow(DateLocal) >= 6 AS weekend, sum(Demand_kW) / count(DISTINCT window_start_utc) AS kw
                FROM m JOIN assets a ON a.asset_id = m.AssetId JOIN roles r USING (asset_type)
                WHERE Phase = 'ALL' AND r.meter_role = 'end_use_load' AND IsReliableWindow = 1
                  AND window_start_utc >= '2025-06-01' AND window_start_utc < '2025-11-01'
                GROUP BY 1, 2 ORDER BY 1""")

# --- 6) Figures ---
fig, ax = plt.subplots(figsize=(9, 4))
ax.bar(monthly.month.dt.strftime("%Y-%m"), monthly.energy_kwh, color="#2a6fdb")
ax.set(title="Énergie mensuelle des charges finales (kWh)", ylabel="kWh")
ax.tick_params(axis="x", rotation=45)
fig.tight_layout(); fig.savefig(OUT / "figures/01_monthly_energy.png"); plt.close(fig)

fig, ax = plt.subplots(figsize=(9, 4))
for weekend, label in [(False, "jours ouvrés"), (True, "week-end")]:
    h = hourly[hourly.weekend == weekend]
    ax.plot(h.hour, h.kw, marker="o", label=label)
ax.set(title="Profil horaire moyen, charges finales (juin-oct. 2025)", xlabel="heure locale", ylabel="kW")
ax.legend(); fig.tight_layout(); fig.savefig(OUT / "figures/02_hourly_profile.png"); plt.close(fig)

# --- 7) Tables CSV et rapport Markdown ---
for name, df in {"quality_checks": quality, "by_asset": by_asset, "outliers": outliers,
                 "energy_by_role": by_role, "monthly_end_use": monthly}.items():
    df.to_csv(OUT / f"tables/{name}.csv", index=False)
report = [
    "# Phase 1 - Profil du dataset (généré par scripts/phase1_data_understanding.py)", "",
    "## Structure", *[f"- {k} : {v}" for k, v in facts.items()], "", structure.to_markdown(index=False), "",
    "## Valeurs manquantes", missing[missing[0] > 0].to_markdown(), "",
    "## Contrôles de qualité (0 attendu)", quality.to_markdown(index=False), "",
    "## Par équipement (phase ALL) : fiabilité, énergie, présence de la phase L3", by_asset.to_markdown(index=False, floatfmt=".2f"), "",
    "## Valeurs extrêmes (Tukey, Demand_kW > Q3 + 3 IQR)", outliers.head(15).to_markdown(index=False), "",
    "## Exploration",
    f"- Énergie phase ALL : {energy_all:,.3f} kWh ; somme de toutes les lignes : {energy_rows:,.3f} kWh "
    f"(ratio {energy_rows / energy_all:.3f} : ALL = L1+L2+L3, il faut filtrer Phase = 'ALL')", "",
    by_role.to_markdown(index=False, floatfmt=".3f"), "",
    "![Énergie mensuelle](figures/01_monthly_energy.png)", "![Profil horaire](figures/02_hourly_profile.png)",
]
(OUT / "data_profile.md").write_text("\n".join(report), encoding="utf-8")
print(quality.to_string(index=False))
print(f"Énergie ALL = {energy_all:,.3f} kWh -> {OUT / 'data_profile.md'}")
