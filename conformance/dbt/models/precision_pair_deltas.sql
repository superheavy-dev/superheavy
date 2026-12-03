{{ config(materialized='view') }}

select
    p.id,
    p.kind,
    k.min_nanos,
    k.max_nanos,
    datediff('nanosecond', p.a_ntz, p.b_ntz) as ntz_nanos,
    datediff('nanosecond', p.a_ltz, p.b_ltz) as ltz_nanos,
    datediff('nanosecond', p.a_tz, p.b_tz) as tz_nanos,
    p.a_ntz = p.b_ntz as ntz_equal
from {{ source('testdata', 'PRECISION_PAIRS') }} as p
join {{ ref('precision_kinds') }} as k on k.kind = p.kind
