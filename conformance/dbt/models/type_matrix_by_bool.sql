{{ config(materialized='table') }}

select
    bool,
    count(*) as row_count,
    count(n10_2) as n10_2_count,
    sum(n10_2) as n10_2_sum,
    min(d) as min_d,
    max(ntz9) as max_ntz9,
    max(tz9) as max_tz9,
    count_if(is_object(o)) as object_count,
    sum(array_size(a)) as array_elements
from {{ source('testdata', 'TYPE_MATRIX') }}
group by bool
