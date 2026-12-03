select *
from {{ ref('precision_pair_deltas') }}
where ntz_nanos not between min_nanos and max_nanos
   or ltz_nanos not between min_nanos and max_nanos
   or tz_nanos not between min_nanos and max_nanos
   or ntz_equal != (kind = 'equal')
