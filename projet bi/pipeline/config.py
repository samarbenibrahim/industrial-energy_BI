"""Configuration commune : chemins du projet et variables d'environnement (.env)."""
import os
from pathlib import Path

from dotenv import load_dotenv

# --- Dossiers du projet ---
ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")                                   # lit le fichier .env s'il existe
PARQUET_DIR = ROOT / "data/raw/dataset/data_parquet"        # dataset source (lecture seule)
METADATA_DIR = ROOT / "data/raw/dataset/metadata"           # référentiels (AssetList, journal qualité)
LAKE_DIR = ROOT / "data/lake"                               # "bucket S3" local quand S3_ENDPOINT est vide
DBT_DIR = ROOT / "dbt/industrial_energy"
REPORTS_DIR = ROOT / "reports"

# --- Services (valeurs de .env, sinon valeurs par défaut du docker-compose) ---
POSTGRES_DSN = os.getenv("POSTGRES_DSN", "host=localhost port=5432 dbname=energy user=energy password=energy")
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
S3_ENDPOINT = os.getenv("S3_ENDPOINT", "")                  # vide = dossier local data/lake
S3_BUCKET = os.getenv("S3_BUCKET", "industrial-energy")
WAREHOUSE = os.getenv("WAREHOUSE_TARGET", "duckdb")          # duckdb (local) ou snowflake
DUCKDB_PATH = os.getenv("DUCKDB_PATH", str(ROOT / "data/warehouse/industrial_energy.duckdb"))

# --- Tables copiées par le CDC (PostgreSQL -> Kafka -> S3 -> Raw) ---
TABLES = ["assets", "meter_quality_log", "energy_measurements"]

# --- Renommage des colonnes Parquet -> noms SQL ---
COLUMNS = {
    "AssetId": "asset_id", "Phase": "phase", "window_start_utc": "window_start_utc",
    "HourLocal": "hour_local", "DateLocal": "date_local", "Energy_kWh_15m": "energy_kwh_15m",
    "Demand_kW": "demand_kw", "AvgPower_kW_15m": "avg_power_kw_15m", "SecondsObserved": "seconds_observed",
    "IsReliableWindow": "is_reliable_window", "SecondsReliable": "seconds_reliable",
}
