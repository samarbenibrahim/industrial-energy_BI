-- BUSINESS READY : KPI du site par mois.
-- La consommation du site = somme des charges finales (end_use_load) seulement :
-- le compteur réseau et les tableaux contiennent déjà ces charges (double comptage sinon).
select
    month_utc,
    count(distinct asset_id)                                                   as active_assets,        -- K10
    sum(case when meter_role = 'end_use_load' then energy_kwh_15m else 0 end) as end_use_energy_kwh,   -- K01 site
    sum(case when meter_role = 'grid_import' then energy_kwh_15m else 0 end)  as grid_import_energy_kwh
from {{ ref('fct_energy_15m') }}
group by month_utc
