"""The embedded analytics workload: a generated multi-tenant sales dataset and the dashboard tiles each viewer loads."""

import dataclasses

TENANTS = 500
SKEW = 2.2
DATASET_END = "2026-01-01"

REGIONS = ("North America", "Europe", "Asia Pacific", "Latin America", "Middle East and Africa")
CHANNELS = ("web", "mobile", "partner", "retail")


@dataclasses.dataclass(frozen=True)
class Tile:
    name: str
    kind: str
    sql: str


TILES = (
    Tile(
        "kpi_month",
        "KPI rollup",
        """select count(*) as orders, sum(AMOUNT) as revenue, avg(AMOUNT) as avg_order, count(distinct CUSTOMER_ID) as customers
from {schema}.ORDERS
where TENANT_ID = '{tenant}'{fresh} and STATUS = 'completed' and ORDER_DATE >= '2025-12-01' and ORDER_DATE < '2026-01-01'""",
    ),
    Tile(
        "daily_revenue_90d",
        "time series",
        """select ORDER_DATE as day, count(*) as orders, sum(AMOUNT) as revenue
from {schema}.ORDERS
where TENANT_ID = '{tenant}'{fresh} and STATUS = 'completed' and ORDER_DATE >= '2025-10-03' and ORDER_DATE < '2026-01-01'
group by ORDER_DATE
order by day""",
    ),
    Tile(
        "monthly_by_region",
        "time series",
        """select date_trunc('month', ORDER_DATE) as month, REGION, count(*) as orders, sum(AMOUNT) as revenue
from {schema}.ORDERS
where TENANT_ID = '{tenant}'{fresh} and STATUS = 'completed'
group by date_trunc('month', ORDER_DATE), REGION
order by month, REGION""",
    ),
    Tile(
        "top_categories_30d",
        "top-N group-by",
        """select CATEGORY, count(*) as orders, sum(AMOUNT) as revenue
from {schema}.ORDERS
where TENANT_ID = '{tenant}'{fresh} and STATUS = 'completed' and ORDER_DATE >= '2025-12-02' and ORDER_DATE < '2026-01-01'
group by CATEGORY
qualify row_number() over (order by sum(AMOUNT) desc, CATEGORY) <= 10
order by revenue desc, CATEGORY""",
    ),
    Tile(
        "top_customers_90d",
        "top-N join",
        """select c.CUSTOMER_ID, c.SEGMENT, c.COUNTRY, count(*) as orders, sum(o.AMOUNT) as revenue
from {schema}.ORDERS o
join {schema}.CUSTOMERS c on c.TENANT_ID = o.TENANT_ID and c.CUSTOMER_ID = o.CUSTOMER_ID
where o.TENANT_ID = '{tenant}'{fresh} and c.TENANT_ID = '{tenant}' and o.STATUS = 'completed' and o.ORDER_DATE >= '2025-10-03' and o.ORDER_DATE < '2026-01-01'
group by c.CUSTOMER_ID, c.SEGMENT, c.COUNTRY
qualify row_number() over (order by sum(o.AMOUNT) desc, c.CUSTOMER_ID) <= 10
order by revenue desc, c.CUSTOMER_ID""",
    ),
    Tile(
        "segment_mix_90d",
        "join group-by",
        """select c.SEGMENT, o.CHANNEL, count(distinct o.CUSTOMER_ID) as customers, sum(o.AMOUNT) as revenue
from {schema}.ORDERS o
join {schema}.CUSTOMERS c on c.TENANT_ID = o.TENANT_ID and c.CUSTOMER_ID = o.CUSTOMER_ID
where o.TENANT_ID = '{tenant}'{fresh} and c.TENANT_ID = '{tenant}' and o.ORDER_DATE >= '2025-10-03' and o.ORDER_DATE < '2026-01-01'
group by c.SEGMENT, o.CHANNEL
order by c.SEGMENT, o.CHANNEL""",
    ),
    Tile(
        "status_funnel_qtd",
        "KPI rollup",
        """select STATUS, count(*) as orders, sum(AMOUNT) as amount
from {schema}.ORDERS
where TENANT_ID = '{tenant}'{fresh} and ORDER_DATE >= '2025-10-01' and ORDER_DATE < '2026-01-01'
group by STATUS
order by STATUS""",
    ),
    Tile(
        "drilldown_7d",
        "filtered drill-down",
        """select ORDER_ID, ORDER_TS, CUSTOMER_ID, CATEGORY, QUANTITY, AMOUNT
from {schema}.ORDERS
where TENANT_ID = '{tenant}'{fresh} and REGION = '{region}' and CHANNEL = '{channel}' and ORDER_DATE >= '2025-12-25' and ORDER_DATE < '2026-01-01'
qualify row_number() over (order by AMOUNT desc, ORDER_ID) <= 50
order by AMOUNT desc, ORDER_ID""",
    ),
)


def tenant_id(index: int) -> str:
    return f"T{index:04d}"


def viewer_tenant(viewer: int, viewers: int) -> str:
    """The tenant viewer `viewer` of `viewers` watches, spread over tenants with the same skew as the data.

    Viewers are placed at evenly spaced quantiles, so every run with the same viewer count asks for
    the same tenants and large tenants get proportionally more viewers, as they do in production.
    """
    quantile = (viewer + 0.5) / viewers
    return tenant_id(min(TENANTS, int(TENANTS * quantile**SKEW) + 1))


def statement(tile: Tile, schema: str, tenant: str, step: int, fresh: str = "") -> str:
    """The tile's SQL for one request. A non-empty `fresh` adds a predicate no row fails, so the
    statement text is new and no result cache on either side can answer it."""
    return tile.sql.format(
        schema=schema,
        tenant=tenant,
        fresh=f" and CATEGORY <> '{fresh}'" if fresh else "",
        region=REGIONS[step % len(REGIONS)],
        channel=CHANNELS[(step // len(REGIONS)) % len(CHANNELS)],
    )


def requests(viewer: int, viewers: int, schema: str, cached: bool, cell: str):
    """The endless request stream of one viewer: its dashboard's tiles in order, drill-down filters
    varying per load. Unless `cached`, every statement text is unique across viewers and across
    cells, as long as every cell passes its own `cell`."""
    tenant = viewer_tenant(viewer, viewers)
    step = viewer
    sent = 0
    while True:
        offset = step % len(TILES)
        for i in range(len(TILES)):
            tile = TILES[(offset + i) % len(TILES)]
            sent += 1
            yield tile, statement(tile, schema, tenant, step, "" if cached else f"~{cell}.{viewer}.{sent}")
        step += 1
