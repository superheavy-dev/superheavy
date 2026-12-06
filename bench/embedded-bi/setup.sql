-- Generates the dataset in the current database: 20 million orders across 500 tenants with a
-- power-law size skew over calendar year 2025, and 2,000 customers per tenant. Every value is
-- derived from HASH of the row number, so each run produces the same rows.
create schema if not exists identifier($schema);
use schema identifier($schema);
create or replace table ORDERS as
with r as (
  select seq8() as n,
    (abs(hash(seq8(), 1)) % 1000000) / 1000000 as u1,
    (abs(hash(seq8(), 2)) % 1000000) / 1000000 as u2,
    (abs(hash(seq8(), 3)) % 1000000) / 1000000 as u3,
    (abs(hash(seq8(), 4)) % 1000000) / 1000000 as u4,
    (abs(hash(seq8(), 5)) % 1000000) / 1000000 as u5,
    (abs(hash(seq8(), 6)) % 1000000) / 1000000 as u6,
    (abs(hash(seq8(), 7)) % 1000000) / 1000000 as u7,
    (abs(hash(seq8(), 8)) % 1000000) / 1000000 as u8,
    (abs(hash(seq8(), 9)) % 1000000) / 1000000 as u9
  from table(generator(rowcount => 20000000))
)
select
  'T' || lpad(to_varchar(floor(500 * power(u1, 2.2))::int + 1), 4, '0') as TENANT_ID,
  n + 1 as ORDER_ID,
  dateadd(second, floor(u2 * 31536000)::int, '2025-01-01 00:00:00'::timestamp_ntz) as ORDER_TS,
  floor(u3 * 2000)::int + 1 as CUSTOMER_ID,
  get(array_construct('North America', 'Europe', 'Asia Pacific', 'Latin America', 'Middle East and Africa'), floor(u4 * 5)::int)::varchar as REGION,
  get(array_construct('web', 'mobile', 'partner', 'retail'), floor(u5 * 4)::int)::varchar as CHANNEL,
  get(array_construct('Apparel', 'Beauty', 'Books', 'Electronics', 'Garden', 'Grocery', 'Home', 'Office', 'Outdoors', 'Pets', 'Sports', 'Toys'), floor(u6 * 12)::int)::varchar as CATEGORY,
  case when u7 < 0.85 then 'completed' when u7 < 0.90 then 'returned' when u7 < 0.95 then 'cancelled' else 'pending' end as STATUS,
  (floor(u8 * 5)::int + 1)::number(4, 0) as QUANTITY,
  ((floor(u8 * 5)::int + 1) * round(5 + u9 * 495, 2))::number(12, 2) as AMOUNT,
  to_date(dateadd(second, floor(u2 * 31536000)::int, '2025-01-01 00:00:00'::timestamp_ntz)) as ORDER_DATE
from r
order by TENANT_ID, ORDER_TS;
create or replace table CUSTOMERS as
with r as (
  select seq8() as n,
    (abs(hash(seq8(), 11)) % 1000000) / 1000000 as u1,
    (abs(hash(seq8(), 12)) % 1000000) / 1000000 as u2,
    (abs(hash(seq8(), 13)) % 1000000) / 1000000 as u3
  from table(generator(rowcount => 1000000))
)
select
  'T' || lpad(to_varchar(floor(n / 2000)::int + 1), 4, '0') as TENANT_ID,
  (n % 2000)::int + 1 as CUSTOMER_ID,
  get(array_construct('Enterprise', 'Mid-market', 'Small business', 'Consumer'), floor(u1 * 4)::int)::varchar as SEGMENT,
  get(array_construct('US', 'CA', 'MX', 'BR', 'GB', 'DE', 'FR', 'IN', 'JP', 'AU'), floor(u2 * 10)::int)::varchar as COUNTRY,
  dateadd(day, floor(u3 * 1460)::int, '2021-01-01'::date) as SIGNUP_DATE
from r
order by TENANT_ID, CUSTOMER_ID;
select count(*) as orders, count(distinct TENANT_ID) as tenants, sum(AMOUNT) as amount from ORDERS;
