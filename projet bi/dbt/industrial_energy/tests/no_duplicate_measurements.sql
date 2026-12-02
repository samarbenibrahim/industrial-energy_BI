-- Test : après dédoublonnage CDC, chaque (équipement, phase, fenêtre) n'existe qu'une fois.
-- Le test échoue si cette requête renvoie au moins une ligne.
select asset_id, phase, window_start_utc, count(*) as n
from {{ ref('cln_energy_measurements') }}
group by asset_id, phase, window_start_utc
having count(*) > 1
