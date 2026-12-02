-- Test : la même énergie totale (Phase ALL) dans CLEANED, dans la table de faits et dans les KPI mensuels.
-- Le test échoue si cette requête renvoie une ligne.
with t as (
    select
        (select sum(energy_kwh_15m) from {{ ref('cln_energy_measurements') }} where phase = 'ALL') as cleaned,
        (select sum(energy_kwh_15m) from {{ ref('fct_energy_15m') }})                             as fact,
        (select sum(energy_kwh) from {{ ref('kpi_asset_monthly') }})                              as kpi
)
select * from t
where abs(cleaned - fact) > 1e-6 or abs(cleaned - kpi) > 1e-6
