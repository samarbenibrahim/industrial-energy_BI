-- BUSINESS READY : table de faits, 1 ligne par équipement et par 15 min.
-- Seulement Phase = 'ALL' (= L1+L2+L3) : sinon l'énergie serait comptée deux fois.

-- 1) fenêtres couvertes par un défaut de compteur documenté
with issues as (
    select distinct m.asset_id, m.window_start_utc
    from {{ ref('cln_energy_measurements') }} m
    join {{ ref('cln_meter_quality_log') }} q
      on q.asset_id = m.asset_id and m.window_start_utc >= q.issue_start_utc and m.window_start_utc < q.issue_end_utc
    where m.phase = 'ALL'
)

-- 2) mesures ALL + rôle du compteur + drapeau "défaut documenté"
select m.asset_id, a.meter_role, m.window_start_utc, m.date_local, m.month_utc, m.hour_local,
       m.is_weekend, m.is_night, m.energy_kwh_15m, m.demand_kw, m.is_reliable_window,
       i.asset_id is not null as has_logged_issue
from {{ ref('cln_energy_measurements') }} m
join {{ ref('cln_assets') }} a on a.asset_id = m.asset_id
left join issues i on i.asset_id = m.asset_id and i.window_start_utc = m.window_start_utc
where m.phase = 'ALL'
