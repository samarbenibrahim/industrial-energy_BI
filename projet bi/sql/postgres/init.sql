-- Base source (RDBMS). Les fichiers Parquet y sont chargés par pipeline/extract_load.py,
-- puis Debezium lit le journal WAL de PostgreSQL (wal_level=logical) : c'est la base qui produit
-- le flux CDC, pas les fichiers.

-- Référentiel des 43 équipements (AssetList.csv)
CREATE TABLE IF NOT EXISTS assets (
    asset_id TEXT PRIMARY KEY,
    asset_type TEXT NOT NULL,
    em_manufacturer TEXT, em_model TEXT, em_communication_protocol TEXT, em_acquisition_pathway TEXT,
    stream_start_utc TEXT, stream_end_utc TEXT,           -- format source : JJ/MM/AAAA HH:MM
    is_submeter BOOLEAN,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Journal des défauts de compteurs (meter_data_quality_log.csv)
CREATE TABLE IF NOT EXISTS meter_quality_log (
    asset_id TEXT NOT NULL REFERENCES assets,
    issue_type TEXT NOT NULL, issue_detail TEXT NOT NULL,
    asset_stream_start TEXT, asset_stream_end TEXT,
    issue_start TEXT NOT NULL, issue_end TEXT,
    issue_persisted_to_stream_end BOOLEAN,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (asset_id, issue_type, issue_detail, issue_start)
);

-- Mesures 15 min (Parquet Gold). Clé naturelle = (équipement, phase, début de fenêtre)
CREATE TABLE IF NOT EXISTS energy_measurements (
    asset_id TEXT NOT NULL REFERENCES assets,
    phase TEXT NOT NULL CHECK (phase IN ('L1', 'L2', 'L3', 'ALL')),
    window_start_utc TIMESTAMPTZ NOT NULL,
    hour_local SMALLINT NOT NULL,
    date_local TEXT NOT NULL,                            -- AAAA-MM-JJ (texte = même format via Debezium)
    energy_kwh_15m DOUBLE PRECISION NOT NULL CHECK (energy_kwh_15m >= 0),
    demand_kw DOUBLE PRECISION NOT NULL,
    avg_power_kw_15m DOUBLE PRECISION,                   -- NULL dans la source si seconds_reliable = 0
    seconds_observed DOUBLE PRECISION NOT NULL,
    is_reliable_window SMALLINT NOT NULL,
    seconds_reliable DOUBLE PRECISION NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (asset_id, phase, window_start_utc)
);

-- Publication lue par Debezium (les 3 tables ci-dessus)
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'energy_cdc_pub') THEN
        CREATE PUBLICATION energy_cdc_pub FOR TABLE assets, meter_quality_log, energy_measurements;
    END IF;
END $$;
