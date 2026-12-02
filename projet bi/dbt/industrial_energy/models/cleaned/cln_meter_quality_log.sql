-- CLEANED : périodes de défaut documentées pour chaque compteur (journal qualité du dataset).

-- 1) lire les champs JSON bruts
with events as (
    select
        {{ jget('asset_id') }}                       as asset_id,
        {{ jget('issue_type') }}                     as issue_type,
        {{ jget('issue_detail') }}                   as issue_detail,
        {{ jget('issue_start') }}                    as issue_start,
        {{ jget('issue_end') }}                      as issue_end,
        cast({{ jget('__lsn') }} as bigint)          as cdc_lsn,
        cast({{ jget('__source_ts_ms') }} as bigint) as cdc_ts_ms,
        {{ jget('__op') }}                           as cdc_op,
        {{ jget('__deleted') }}                      as cdc_deleted,
        _loaded_at
    from {{ source('raw', 'meter_quality_log') }}
),

-- 2) dernière version de chaque défaut
latest as (
    {{ latest_version('events', 'asset_id, issue_type, issue_detail, issue_start') }}
)

-- 3) dates typées ; sans date de fin, le défaut dure jusqu'à la fin du dataset
select asset_id, issue_type, issue_detail,
       {{ parse_dmy('issue_start') }}                                                as issue_start_utc,
       coalesce({{ parse_dmy('issue_end') }}, cast('2026-01-01 00:00:00' as timestamp)) as issue_end_utc
from latest
