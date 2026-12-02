{# Petites fonctions SQL : la même requête dbt marche sur Snowflake (default__) et sur DuckDB (duckdb__). #}

{# Schéma = nom exact de la couche (cleaned / business_ready), sans préfixe #}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {{ (custom_schema_name or target.schema) | trim }}
{%- endmacro %}

{# Lire un champ texte de l'événement JSON brut (colonne record de la couche RAW) #}
{% macro jget(field) -%}{{ adapter.dispatch('jget')(field) }}{%- endmacro %}
{% macro default__jget(field) -%}record:"{{ field }}"::varchar{%- endmacro %}
{% macro duckdb__jget(field) -%}(record ->> '{{ field }}'){%- endmacro %}

{# '2025-06-14T00:00:00Z' ou '...+00:00' (toujours UTC) -> TIMESTAMP #}
{% macro utc_ts(col) -%}cast(replace(left({{ col }}, 19), 'T', ' ') as timestamp){%- endmacro %}

{# Dates du référentiel au format 'JJ/MM/AAAA HH:MM' -> TIMESTAMP #}
{% macro parse_dmy(col) -%}{{ adapter.dispatch('parse_dmy')(col) }}{%- endmacro %}
{% macro default__parse_dmy(col) -%}try_to_timestamp_ntz({{ col }}, 'DD/MM/YYYY HH24:MI'){%- endmacro %}
{% macro duckdb__parse_dmy(col) -%}try_strptime({{ col }}, '%d/%m/%Y %H:%M'){%- endmacro %}

{# Jour de la semaine ISO : 1 = lundi ... 7 = dimanche #}
{% macro iso_dow(col) -%}{{ adapter.dispatch('iso_dow')(col) }}{%- endmacro %}
{% macro default__iso_dow(col) -%}dayofweekiso({{ col }}){%- endmacro %}
{% macro duckdb__iso_dow(col) -%}isodow({{ col }}){%- endmacro %}

{# Garder la dernière version CDC de chaque clé et retirer les lignes supprimées dans la source.
   Ordre : position dans le WAL (__lsn), puis heure du commit, puis date de chargement. #}
{% macro latest_version(relation, keys) -%}
    select * from (
        -- 1) numéroter les versions de chaque clé, la plus récente = 1
        select *, row_number() over (partition by {{ keys }}
                  order by cdc_lsn desc nulls last, cdc_ts_ms desc nulls last, _loaded_at desc) as version_rank
        from {{ relation }}
    ) v
    -- 2) garder la plus récente, sauf si c'est une suppression (après le classement, sinon l'ancienne version reviendrait)
    where version_rank = 1 and coalesce(cdc_op, 'r') <> 'd' and coalesce(cdc_deleted, 'false') <> 'true'
{%- endmacro %}
