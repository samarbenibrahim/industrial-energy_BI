"""Prépare des tables CSV compactes pour Power BI Desktop."""
import pandas as pd
from common import PROCESSED, POWERBI, ensure_dirs

def main():
    ensure_dirs()
    source = PROCESSED / "measurements.parquet"
    if not source.exists():
        raise FileNotFoundError("Exécutez phase2_ingest.py d'abord.")
    columns = ["AssetId", "Phase", "window_start_utc", "Energy_kWh_15m",
               "Demand_kW", "IsReliableWindow", "ReliableCoveragePct"]
    df = pd.read_parquet(source, columns=columns)
    # Filtre métier anti-double comptage + fiabilité.
    df = df[(df["Phase"] == "ALL") & (df["IsReliableWindow"] == 1)].copy()
    df["date_utc"] = pd.to_datetime(df["window_start_utc"], utc=True).dt.date
    daily = df.groupby(["AssetId", "date_utc"], as_index=False).agg(
        energy_kwh=("Energy_kWh_15m", "sum"),
        average_demand_kw=("Demand_kW", "mean"),
        peak_demand_kw=("Demand_kW", "max"),
        reliable_windows=("Demand_kW", "count"),
        avg_reliable_coverage_pct=("ReliableCoveragePct", "mean"))
    daily.to_csv(POWERBI / "daily_energy_by_asset.csv", index=False)
    assets_path = PROCESSED.parent / "raw" / "dataset" / "metadata" / "AssetList.csv"
    if assets_path.exists():
        pd.read_csv(assets_path).to_csv(POWERBI / "dim_asset.csv", index=False)
    anomaly_file = PROCESSED / "anomalies.csv"
    if anomaly_file.exists():
        pd.read_csv(anomaly_file).to_csv(POWERBI / "anomalies.csv", index=False)
    print(f"Exports Power BI créés dans : {POWERBI}")

if __name__ == "__main__":
    main()
