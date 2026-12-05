{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='id',
    file_format='delta',
    location_root='s3a://' ~ env_var('P15_BUCKET') ~ '/models'
) }}

with ranked as (
    select
        id,
        revision,
        amount_minor,
        event_time,
        row_number() over (
            partition by id order by revision desc, event_time desc
        ) as sequence_number
    from {{ source('fixture', 'input_events') }}
)
select id, revision, amount_minor, event_time
from ranked
where sequence_number = 1
{% if var('inject_sql_failure', false) %}
    and missing_failure_probe_column = 1
{% endif %}
