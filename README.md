# Industrial Energy BI — Phases 1 à 8

Projet BI de suivi énergétique industriel et détection non supervisée d'anomalies.

## Architecture
1. Cadrage & organisation : Jira, GitHub, Docker
2. Sources & ingestion : Python + Parquet
3. Transmission & stockage : Kafka, Debezium (CDC PostgreSQL), S3 compatible MinIO
4. Entrepôt : Snowflake
5. Transformations : dbt
6. Orchestration : Apache Airflow
7. Détection d'anomalies : Isolation Forest
8. Reporting : Power BI

Le dataset Zenodo 19180972 contient des mesures Gold agrégées toutes les 15 minutes. Il ne contient pas les mesures électriques brutes.

## Sortie du pipeline et organisation du warehouse

La sortie tabulaire complète du dataset nettoyé est `cleaned.cln_energy_measurements` : une ligne par équipement, phase et fenêtre de 15 minutes. Elle conserve les phases `L1`, `L2`, `L3` et `ALL`.

| Schéma | Contenu |
|---|---|
| `raw` | Événements source JSON, conservés pour traçabilité |
| `cleaned` | Données typées et dédupliquées, dont `cln_energy_measurements` |
| `business_ready` | Tables BI : `fct_energy_15m`, dimensions et KPI |

`business_ready.fct_energy_15m` est la table de faits BI : elle ne garde que `phase = 'ALL'` pour éviter le double comptage. Les deux tables sont matérialisées par dbt. Pour consulter la table complète nettoyée :

```sql
SELECT *
FROM cleaned.cln_energy_measurements
ORDER BY window_start_utc, asset_id, phase
LIMIT 100;
```

Le warehouse local est `data/warehouse/industrial_energy.duckdb`. Le pipeline conserve les couches `raw`, `cleaned` et `business_ready` séparées ; il ne supprime pas les données RAW.

## Phases 1, 2, 3 et 6

| Phase | Commande | Documentation |
|---|---|---|
| 1 — Data Understanding | `python scripts/phase1_data_understanding.py` | `docs/PHASE1_DATA_UNDERSTANDING.md`, `reports/phase1/` |
| 2 — KPI (10 KPI) | — | `docs/PHASE2_KPI.md` |
| 3 — Pipeline ETL | `python -m pipeline.run_local` | `docs/PHASE3_ETL_PIPELINE.md` |
| 6 — Tests et validation | `python -m pytest -v` | `docs/PHASE6_TESTS_VALIDATION.md`, `reports/phase6/` |

Les scripts `phase7_anomalies.py` (ML) et `phase8_powerbi_export.py` sont conservés, mais hors de ces phases.

## Installation (Windows, Python 3.12)
```bash
py -3.12 -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
set PYTHONUTF8=1
python -m pipeline.run_local        # pipeline complet sans Docker (~11 min)
python -m pytest -v                 # tests
```

## Avec Docker (architecture complète)
Copier `.env.example` en `.env`, puis `docker compose up -d` et déclarer le connecteur Debezium (voir `docs/PHASE3_ETL_PIPELINE.md`).
Airflow : http://localhost:8080 — MinIO : http://localhost:9001 — Debezium : http://localhost:8083.

## Snowflake
Exécuter `sql/snowflake/warehouse.sql`, remplir `SNOWFLAKE_*` dans `.env`, puis :
`python -m pipeline.to_warehouse` et `cd dbt/industrial_energy && dbt build --profiles-dir . --target snowflake`.

## Règles métier obligatoires
- Filtrer `Phase = 'ALL'` pour éviter le double comptage avec L1/L2/L3.
- Sur `ALL`, utiliser `Demand_kW` comme puissance totale, pas `AvgPower_kW_15m`.
- Filtrer `IsReliableWindow = 1` pour les analyses de consommation fiables.
- `ahu_a` et `mix_b` ont une phase L3 absente à partir de mars 2025.
- Le journal qualité décrit des défauts métrologiques, pas des anomalies énergétiques labellisées.
- Tenir compte de la mise en service progressive des 43 compteurs.

Historique : `docs/PHASE_1_TO_8_PLAN.md`.
