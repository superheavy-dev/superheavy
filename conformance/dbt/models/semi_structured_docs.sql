{{ config(materialized='incremental', unique_key='id', incremental_strategy='merge') }}

select
    id,
    doc,
    typeof(doc) as doc_type,
    doc:k as k
from {{ source('testdata', 'SEMI_STRUCTURED') }}
{% if is_incremental() %}
where id > (select max(id) - 5 from {{ this }})
{% endif %}
