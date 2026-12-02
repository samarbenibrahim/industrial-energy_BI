from pathlib import Path
from dotenv import load_dotenv

# Centralise les chemins pour éviter de les répéter dans chaque script.
ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")
RAW_PARQUET = ROOT / "data" / "raw" / "dataset" / "data_parquet"
PROCESSED = ROOT / "data" / "processed"
POWERBI = PROCESSED / "powerbi"

def ensure_dirs():
    PROCESSED.mkdir(parents=True, exist_ok=True)
    POWERBI.mkdir(parents=True, exist_ok=True)
