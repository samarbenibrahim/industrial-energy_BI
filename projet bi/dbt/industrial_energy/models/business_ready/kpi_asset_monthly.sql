-- BUSINESS READY : KPI K01 à K09 par équipement et par mois (définitions : docs/PHASE2_KPI.md).
-- Les puissances (K02-K05) n'utilisent que les fenêtres fiables (is_reliable_window).

-- 1) agrégats de base
with m as (
    select
        asset_id, meter_role, month_utc,
        count(*)                                                                    as windows,
        sum(energy_kwh_15m)                                                         as energy_kwh,
        sum(case when is_night then energy_kwh_15m else 0 end)                      as night_kwh,
        sum(case when is_weekend then energy_kwh_15m else 0 end)                    as weekend_kwh,   -- 0 si aucun week-end dans le mois
        avg(case when is_reliable_window then demand_kw end)                        as avg_demand_kw,
        max(case when is_reliable_window then demand_kw end)                        as peak_demand_kw,
        percentile_cont(0.05) within group (order by case when is_reliable_window then demand_kw end) as baseload_kw,
        sum(case when is_reliable_window then 1 else 0 end)                         as reliable_windows,
        sum(case when has_logged_issue then 1 else 0 end)                           as issue_windows
    from {{ ref('fct_energy_15m') }}
    group by asset_id, meter_role, month_utc
)

-- 2) KPI (nullif évite la division par zéro)
select
    asset_id, meter_role, month_utc, windows,
    energy_kwh,                                                         -- K01 énergie consommée (kWh)
    avg_demand_kw,                                                      -- K02 puissance moyenne (kW)
    peak_demand_kw,                                                     -- K03 pointe (kW)
    100.0 * avg_demand_kw / nullif(peak_demand_kw, 0) as load_factor_pct,   -- K04 facteur de charge (%)
    baseload_kw,                                                        -- K05 charge de base P05 (kW)
    100.0 * night_kwh / nullif(energy_kwh, 0)        as night_share_pct,    -- K06 part nocturne (%)
    100.0 * weekend_kwh / nullif(energy_kwh, 0)      as weekend_share_pct,  -- K07 part week-end (%)
    100.0 * reliable_windows / windows               as reliable_pct,       -- K08 fenêtres fiables (%)
    100.0 * issue_windows / windows                  as logged_issue_pct    -- K09 fenêtres sous défaut (%)
from m
