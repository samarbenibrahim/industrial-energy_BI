"""Détection exploratoire d'anomalies par Isolation Forest, par équipement."""
import os
import pandas as pd
from sklearn.ensemble import IsolationForest
from common import PROCESSED, ensure_dirs

def main():
    ensure_dirs()
    source = PROCESSED / "measurements.parquet"
    if not source.exists():
        raise FileNotFoundError("Exécutez phase2_ingest.py d'abord.")
    cols = ["AssetId", "Phase", "window_start_utc", "Demand_kW", "Energy_kWh_15m", "IsReliableWindow"]
    df = pd.read_parquet(source, columns=cols)
    # On exclut L1/L2/L3 et les fenêtres peu fiables.
    df = df[(df["Phase"] == "ALL") & (df["IsReliableWindow"] == 1)].copy()
    df = df.dropna(subset=["Demand_kW", "Energy_kWh_15m"])
    limit = int(os.getenv("ANOMALY_MAX_ROWS", "0"))
    if limit > 0:
        df = df.head(limit)
    contamination = float(os.getenv("ANOMALY_CONTAMINATION", "0.02"))
    results = []
    # Un modèle par compteur évite de comparer des machines de tailles différentes.
    for asset, group in df.groupby("AssetId"):
        if len(group) < 100:
            continue
        model = IsolationForest(contamination=contamination, random_state=42)
        features = group[["Demand_kW", "Energy_kWh_15m"]]
        group = group.copy()
        group["anomaly_score"] = model.fit_predict(features)
        group["is_anomaly"] = group["anomaly_score"] == -1
        results.append(group[group["is_anomaly"]])
    output = PROCESSED / "anomalies.csv"
    if results:
        pd.concat(results).to_csv(output, index=False)
    else:
        pd.DataFrame(columns=cols + ["anomaly_score", "is_anomaly"]).to_csv(output, index=False)
    print(f"Détection terminée : {output}")

if __name__ == "__main__":
    main()
