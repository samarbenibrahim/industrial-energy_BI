-- CLEANED : une ligne par (équipement, phase, fenêtre de 15 min), typée et dédoublonnée.
-- Les valeurs mesurées ne sont jamais modifiées.

-- 1) lire les champs de l'événement JSON brut (RAW) et leur donner le bon type
with events as (
    select
        {{ jget('asset_id') }}                               as asset_id,
        {{ jget('phase') }}                                  as phase,
        {{ utc_ts(jget('window_start_utc')) }}               as window_start_utc,
        cast({{ jget('date_local') }} as date)               as date_local,
        cast({{ jget('hour_local') }} as integer)            as hour_local,
        cast({{ jget('energy_kwh_15m') }} as double)         as energy_kwh_15m,
        cast({{ jget('demand_kw') }} as double)              as demand_kw,
        cast({{ jget('avg_power_kw_15m') }} as double)       as avg_power_kw_15m,
        cast({{ jget('seconds_observed') }} as double)       as seconds_observed,
        cast({{ jget('seconds_reliable') }} as double)       as seconds_reliable,
        cast({{ jget('is_reliable_window') }} as integer) = 1 as is_reliable_window,
        -- champs techniques du CDC (Debezium) pour garder la bonne version
        cast({{ jget('__lsn') }} as bigint)                  as cdc_lsn,
        cast({{ jget('__source_ts_ms') }} as bigint)         as cdc_ts_ms,
        {{ jget('__op') }}                                   as cdc_op,
        {{ jget('__deleted') }}                              as cdc_deleted,
        _loaded_at
    from {{ source('raw', 'energy_measurements') }}
),

-- 2) garder la dernière version de chaque mesure (le CDC peut envoyer doublons et mises à jour)
latest as (
    {{ latest_version('events', 'asset_id, phase, window_start_utc') }}
)

-- 3) ajouter les attributs de calendrier utiles aux KPI
select
    asset_id, phase, window_start_utc, date_local, hour_local,
    cast(date_trunc('month', window_start_utc) as date)                  as month_utc,
    {{ iso_dow('date_local') }} in (6, 7)                                 as is_weekend,
    hour_local >= 22 or hour_local < 6                                    as is_night,   -- nuit = 22h-6h locale
    energy_kwh_15m, demand_kw, avg_power_kw_15m, seconds_observed, seconds_reliable, is_reliable_window
from latest
