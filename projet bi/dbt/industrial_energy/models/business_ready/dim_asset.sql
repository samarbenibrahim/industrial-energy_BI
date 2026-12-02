-- BUSINESS READY : dimension équipement (axe d'analyse des KPI)
select asset_id, asset_type, asset_family, meter_role, em_manufacturer, em_model, is_submeter
from {{ ref('cln_assets') }}
