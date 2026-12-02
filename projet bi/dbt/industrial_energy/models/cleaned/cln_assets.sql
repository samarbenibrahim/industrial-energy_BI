-- CLEANED : les 43 équipements, dernière version, avec leur famille et leur rôle de compteur.

-- 1) lire les champs JSON bruts
with events as (
    select
        {{ jget('asset_id') }}                       as asset_id,
        {{ jget('asset_type') }}                     as asset_type,
        {{ jget('em_manufacturer') }}                as em_manufacturer,
        {{ jget('em_model') }}                       as em_model,
        {{ parse_dmy(jget('stream_start_utc')) }}    as declared_stream_start_utc,
        {{ jget('is_submeter') }} = 'true'           as is_submeter,
        cast({{ jget('__lsn') }} as bigint)          as cdc_lsn,
        cast({{ jget('__source_ts_ms') }} as bigint) as cdc_ts_ms,
        {{ jget('__op') }}                           as cdc_op,
        {{ jget('__deleted') }}                      as cdc_deleted,
        _loaded_at
    from {{ source('raw', 'assets') }}
),

-- 2) dernière version de chaque équipement
latest as (
    {{ latest_version('events', 'asset_id') }}
)

-- 3) ajouter le rôle du compteur (seed) : sert à éviter de compter deux fois la même énergie
select l.asset_id, l.asset_type, c.asset_family, c.meter_role,
       l.em_manufacturer, l.em_model, l.declared_stream_start_utc, l.is_submeter
from latest l
left join {{ ref('asset_type_classification') }} c on c.asset_type = l.asset_type
