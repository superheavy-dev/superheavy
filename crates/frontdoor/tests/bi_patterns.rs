use superheavy_core::{Ident, SourceId, TableRef};
use superheavy_translate::{
    Allowlist, ColumnDef, Lookup, MemoryCatalog, Refusal, Session, TableDef, translate,
};

struct Pattern {
    id: &'static str,
    tool: Tool,
    shape: &'static str,
    sql: &'static str,
    expected: Route,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Tool {
    Sigma,
    Looker,
    Metabase,
    Hex,
    Embedded,
}

/// What the router does with a statement: serve it from the mirror, or send it to Snowflake
/// because the translator has no translation for these constructs, or because these translated
/// constructs have no differential evidence on the allowlist.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Route {
    Served,
    Unsupported(&'static [&'static str]),
    NotAllowlisted(&'static [&'static str]),
}

#[derive(Debug, PartialEq, Eq)]
enum Actual {
    Served,
    Unsupported(Vec<String>),
    NotAllowlisted(Vec<String>),
    Mixed(Vec<String>),
}

impl Route {
    fn actual(&self) -> Actual {
        let owned = |items: &[&str]| {
            let mut items: Vec<String> = items.iter().map(|i| (*i).to_owned()).collect();
            items.sort();
            items
        };
        match self {
            Route::Served => Actual::Served,
            Route::Unsupported(items) => Actual::Unsupported(owned(items)),
            Route::NotAllowlisted(items) => Actual::NotAllowlisted(owned(items)),
        }
    }
}

const PATTERNS: &[Pattern] = &[
    Pattern {
        id: "sigma-cte-group",
        tool: Tool::Sigma,
        shape: "CTE, GROUP BY ordinal, ORDER BY, LIMIT 25001",
        sql: "with Q1 as (select REGION, sum(AMOUNT) REVENUE from SALES.PUBLIC.ORDERS group by 1) select REGION, REVENUE from Q1 order by REVENUE desc limit 25001",
        expected: Route::NotAllowlisted(&["from:cte"]),
    },
    Pattern {
        id: "sigma-week-case",
        tool: Tool::Sigma,
        shape: "CTE, DATE_TRUNC week, CASE, filter",
        sql: "with Q1 as (select date_trunc('week', ORDERED_ON) WEEK, case SEGMENT when 'ENT' then 'Enterprise' when 'MM' then 'Mid-market' else 'SMB' end SEGMENT_NAME, sum(AMOUNT) REVENUE from SALES.PUBLIC.ORDERS where REGION = 'WEST' group by 1, 2) select WEEK, SEGMENT_NAME, REVENUE from Q1 order by WEEK desc limit 25001",
        expected: Route::Unsupported(&["function:DATE_TRUNC(week,DATE)"]),
    },
    Pattern {
        id: "sigma-moving-average",
        tool: Tool::Sigma,
        shape: "window frame ROWS BETWEEN 3 PRECEDING",
        sql: "with Q1 as (select date_trunc('week', ORDERED_ON) WEEK, sum(AMOUNT) REVENUE from SALES.PUBLIC.ORDERS group by 1) select WEEK, REVENUE, avg(REVENUE) over (order by WEEK rows between 3 preceding and current row) REVENUE_4WK_AVG from Q1 order by WEEK desc limit 25001",
        expected: Route::Unsupported(&[
            "function:DATE_TRUNC(week,DATE)",
            "window that picks among ties:AVG",
        ]),
    },
    Pattern {
        id: "sigma-list-filter",
        tool: Tool::Sigma,
        shape: "IN list filter control",
        sql: "with Q1 as (select REGION, STATUS, AMOUNT from SALES.PUBLIC.ORDERS where REGION in ('WEST', 'EAST')) select STATUS, sum(AMOUNT) REVENUE from Q1 group by STATUS order by STATUS limit 25001",
        expected: Route::NotAllowlisted(&["from:cte", "op:IN(VARCHAR,VARCHAR)"]),
    },
    Pattern {
        id: "sigma-kpi-relative-date",
        tool: Tool::Sigma,
        shape: "KPI, DATEADD relative to CURRENT_DATE",
        sql: "select sum(AMOUNT) REVENUE from SALES.PUBLIC.ORDERS where ORDERED_ON >= dateadd(day, -30, current_date())",
        expected: Route::Unsupported(&["function:CURRENT_DATE()"]),
    },
    Pattern {
        id: "sigma-top-n-qualify",
        tool: Tool::Sigma,
        shape: "QUALIFY ROW_NUMBER top N per group",
        sql: "select REGION, ID, AMOUNT from SALES.PUBLIC.ORDERS qualify row_number() over (partition by REGION order by AMOUNT desc) <= 5 order by REGION, AMOUNT desc limit 25001",
        expected: Route::Unsupported(&["window that picks among ties:ROW_NUMBER"]),
    },
    Pattern {
        id: "sigma-count-distinct",
        tool: Tool::Sigma,
        shape: "COUNT(DISTINCT)",
        sql: "select REGION, count(distinct CUSTOMER_ID) CUSTOMERS from SALES.PUBLIC.ORDERS group by 1 order by 1 limit 25001",
        expected: Route::NotAllowlisted(&["fn:COUNT(DISTINCT NUMBER(*,0))"]),
    },
    Pattern {
        id: "sigma-left-join",
        tool: Tool::Sigma,
        shape: "LEFT JOIN dimension, GROUP BY",
        sql: "with Q1 as (select O.AMOUNT, C.SEGMENT from SALES.PUBLIC.ORDERS O left join SALES.PUBLIC.CUSTOMERS C on O.CUSTOMER_ID = C.ID) select SEGMENT, sum(AMOUNT) REVENUE from Q1 group by SEGMENT order by SEGMENT limit 25001",
        expected: Route::NotAllowlisted(&["from:cte", "join:LEFT JOIN"]),
    },
    Pattern {
        id: "sigma-rollup-subtotals",
        tool: Tool::Sigma,
        shape: "GROUP BY ROLLUP subtotals",
        sql: "select REGION, STATUS, sum(AMOUNT) REVENUE from SALES.PUBLIC.ORDERS group by rollup (REGION, STATUS) order by REGION, STATUS limit 25001",
        expected: Route::Unsupported(&["expression:Rollup"]),
    },
    Pattern {
        id: "sigma-pivot-grouping-sets",
        tool: Tool::Sigma,
        shape: "GROUPING SETS pivot table with totals",
        sql: "select REGION, STATUS, sum(AMOUNT) REVENUE, grouping(REGION, STATUS) G from SALES.PUBLIC.ORDERS group by grouping sets ((REGION, STATUS), (REGION), ()) order by G, REGION, STATUS limit 25001",
        expected: Route::Unsupported(&[
            "expression:GroupingSets",
            "function:GROUPING(VARCHAR,VARCHAR)",
        ]),
    },
    Pattern {
        id: "sigma-json-path",
        tool: Tool::Sigma,
        shape: "VARIANT path and cast",
        sql: "select ATTRS:channel::varchar CHANNEL, count(*) N from SALES.PUBLIC.ORDERS group by 1 order by 1 limit 25001",
        expected: Route::Unsupported(&["semi-structured path", "type:VARIANT"]),
    },
    Pattern {
        id: "sigma-percent-of-total",
        tool: Tool::Sigma,
        shape: "nested aggregate window, percent of total",
        sql: "select REGION, sum(AMOUNT) / sum(sum(AMOUNT)) over () SHARE from SALES.PUBLIC.ORDERS group by REGION order by REGION limit 25001",
        expected: Route::NotAllowlisted(&["op:/(NUMBER(*,2),NUMBER(*,2))"]),
    },
    Pattern {
        id: "looker-dimension-measure",
        tool: Tool::Looker,
        shape: "quoted view.field aliases, COALESCE(SUM), FETCH NEXT",
        sql: "SELECT\n    orders.\"REGION\"  AS \"orders.region\",\n    COALESCE(SUM(orders.\"AMOUNT\" ), 0) AS \"orders.total_amount\"\nFROM \"SALES\".\"PUBLIC\".\"ORDERS\"\n     AS orders\nGROUP BY\n    1\nORDER BY\n    2 DESC\nFETCH NEXT 500 ROWS ONLY",
        expected: Route::Unsupported(&["FETCH"]),
    },
    Pattern {
        id: "looker-month-to-char",
        tool: Tool::Looker,
        shape: "TO_CHAR(DATE_TRUNC month) timeframe",
        sql: "SELECT\n    (TO_CHAR(DATE_TRUNC('month', orders.\"CREATED_AT\" ), 'YYYY-MM')) AS \"orders.created_month\",\n    COUNT(*) AS \"orders.count\"\nFROM \"SALES\".\"PUBLIC\".\"ORDERS\"\n     AS orders\nGROUP BY\n    (DATE_TRUNC('month', orders.\"CREATED_AT\" ))\nORDER BY\n    1 DESC\nFETCH NEXT 500 ROWS ONLY",
        expected: Route::Unsupported(&["FETCH", "function:TO_CHAR(TIMESTAMP_NTZ(6),VARCHAR)"]),
    },
    Pattern {
        id: "looker-timezone",
        tool: Tool::Looker,
        shape: "CONVERT_TIMEZONE query time zone",
        sql: "SELECT\n    (DATE_TRUNC('day', CONVERT_TIMEZONE('UTC', 'America/Los_Angeles', CAST(orders.\"CREATED_AT\"  AS TIMESTAMP_NTZ)))) AS \"orders.created_date\",\n    COUNT(*) AS \"orders.count\"\nFROM \"SALES\".\"PUBLIC\".\"ORDERS\"\n     AS orders\nGROUP BY\n    1\nORDER BY\n    1 DESC\nFETCH NEXT 500 ROWS ONLY",
        expected: Route::Unsupported(&[
            "FETCH",
            "function:CONVERT_TIMEZONE(VARCHAR,VARCHAR,TIMESTAMP_NTZ(9))",
        ]),
    },
    Pattern {
        id: "looker-relative-filter",
        tool: Tool::Looker,
        shape: "last-N-days filter on CURRENT_TIMESTAMP",
        sql: "SELECT\n    orders.\"STATUS\"  AS \"orders.status\",\n    COUNT(*) AS \"orders.count\"\nFROM \"SALES\".\"PUBLIC\".\"ORDERS\"\n     AS orders\nWHERE ((( orders.\"CREATED_AT\"  ) >= ((DATEADD('day', -29, DATE_TRUNC('day', CURRENT_TIMESTAMP())))) AND ( orders.\"CREATED_AT\"  ) < ((DATEADD('day', 30, DATEADD('day', -29, DATE_TRUNC('day', CURRENT_TIMESTAMP())))))))\nGROUP BY\n    1\nORDER BY\n    2 DESC\nFETCH NEXT 500 ROWS ONLY",
        expected: Route::Unsupported(&["FETCH", "function:CURRENT_TIMESTAMP()"]),
    },
    Pattern {
        id: "looker-symmetric-aggregate",
        tool: Tool::Looker,
        shape: "symmetric aggregate SUM(DISTINCT MD5 hash)",
        sql: "SELECT\n    customers.\"SEGMENT\"  AS \"customers.segment\",\n    COALESCE(CAST( ( SUM(DISTINCT (CAST(FLOOR(COALESCE( orders.\"AMOUNT\"  ,0)*(1000000*1.0)) AS DECIMAL(38,0))) + (TO_NUMBER(MD5( orders.\"ID\"  ), 'XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX') % 1.0e27)::NUMERIC(38, 0) ) - SUM(DISTINCT (TO_NUMBER(MD5( orders.\"ID\"  ), 'XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX') % 1.0e27)::NUMERIC(38, 0)) )  AS DOUBLE PRECISION) / CAST((1000000*1.0) AS DOUBLE PRECISION), 0) AS \"orders.total_amount\"\nFROM \"SALES\".\"PUBLIC\".\"CUSTOMERS\"\n     AS customers\nLEFT JOIN \"SALES\".\"PUBLIC\".\"ORDERS\"\n     AS orders ON (customers.\"ID\") = (orders.\"CUSTOMER_ID\")\nGROUP BY\n    1\nORDER BY\n    2 DESC\nFETCH NEXT 500 ROWS ONLY",
        expected: Route::Unsupported(&["FETCH", "function:MD5(NUMBER(*,0))"]),
    },
    Pattern {
        id: "looker-pivot",
        tool: Tool::Looker,
        shape: "pivot via DENSE_RANK/RANK nesting",
        sql: "SELECT * FROM (\nSELECT *, DENSE_RANK() OVER (ORDER BY z___min_rank) as z___pivot_row_rank, RANK() OVER (PARTITION BY z__pivot_col_rank ORDER BY z___min_rank) as z__pivot_col_ordering, CASE WHEN z___min_rank = z___rank THEN 1 ELSE 0 END AS z__is_highest_ranked_cell FROM (\nSELECT *, MIN(z___rank) OVER (PARTITION BY \"orders.region\") as z___min_rank FROM (\nSELECT *, RANK() OVER (ORDER BY \"orders.region\" ASC, z__pivot_col_rank) AS z___rank FROM (\nSELECT *, DENSE_RANK() OVER (ORDER BY \"orders.status\" NULLS LAST) AS z__pivot_col_rank FROM (\nSELECT\n    orders.\"STATUS\"  AS \"orders.status\",\n    orders.\"REGION\"  AS \"orders.region\",\n    COALESCE(SUM(orders.\"AMOUNT\" ), 0) AS \"orders.total_amount\"\nFROM \"SALES\".\"PUBLIC\".\"ORDERS\"\n     AS orders\nGROUP BY\n    1,\n    2) ww\n) bb WHERE z__pivot_col_rank <= 16384\n) aa\n) xx\n) zz\n WHERE (z__pivot_col_rank <= 50 OR z__is_highest_ranked_cell = 1) AND (z___pivot_row_rank <= 500 OR z__pivot_col_ordering = 1) ORDER BY z___pivot_row_rank",
        expected: Route::NotAllowlisted(&[
            "fn:COALESCE(NUMBER(*,2),NUMBER(*,0))",
            "fn:MIN(NUMBER(*,0)) OVER",
            "from:derived",
            "group(NUMBER(*,0))",
            "op:<=(NUMBER(*,0),NUMBER(*,0))",
            "op:AND",
            "op:CASE(NUMBER(*,0))",
        ]),
    },
    Pattern {
        id: "looker-totals",
        tool: Tool::Looker,
        shape: "column totals query, FETCH NEXT 1",
        sql: "SELECT\n    COALESCE(SUM(orders.\"AMOUNT\" ), 0) AS \"orders.total_amount\"\nFROM \"SALES\".\"PUBLIC\".\"ORDERS\"\n     AS orders\nFETCH NEXT 1 ROWS ONLY",
        expected: Route::Unsupported(&["FETCH"]),
    },
    Pattern {
        id: "looker-yesno",
        tool: Tool::Looker,
        shape: "yesno dimension CASE",
        sql: "SELECT\n    (CASE WHEN orders.\"STATUS\" = 'complete'  THEN 'Yes' ELSE 'No' END) AS \"orders.is_complete\",\n    COUNT(*) AS \"orders.count\"\nFROM \"SALES\".\"PUBLIC\".\"ORDERS\"\n     AS orders\nGROUP BY\n    1\nORDER BY\n    2 DESC\nFETCH NEXT 500 ROWS ONLY",
        expected: Route::Unsupported(&["FETCH"]),
    },
    Pattern {
        id: "looker-case-insensitive-filter",
        tool: Tool::Looker,
        shape: "UPPER() = UPPER() string filter",
        sql: "SELECT\n    orders.\"STATUS\"  AS \"orders.status\",\n    COUNT(*) AS \"orders.count\"\nFROM \"SALES\".\"PUBLIC\".\"ORDERS\"\n     AS orders\nWHERE (UPPER(orders.\"REGION\" )) = (UPPER('west'))\nGROUP BY\n    1\nORDER BY\n    2 DESC\nFETCH NEXT 500 ROWS ONLY",
        expected: Route::Unsupported(&["FETCH"]),
    },
    Pattern {
        id: "looker-derived-table",
        tool: Tool::Looker,
        shape: "derived table CTE joined back",
        sql: "WITH customer_facts AS (SELECT\n    orders.\"CUSTOMER_ID\" AS customer_id,\n    SUM(orders.\"AMOUNT\") AS lifetime_value\nFROM \"SALES\".\"PUBLIC\".\"ORDERS\" AS orders\nGROUP BY 1\n)\nSELECT\n    customers.\"SEGMENT\"  AS \"customers.segment\",\n    COALESCE(SUM(customer_facts.lifetime_value ), 0) AS \"customer_facts.total_lifetime_value\"\nFROM \"SALES\".\"PUBLIC\".\"CUSTOMERS\"\n     AS customers\nLEFT JOIN customer_facts ON (customers.\"ID\") = customer_facts.customer_id\nGROUP BY\n    1\nORDER BY\n    2 DESC\nFETCH NEXT 500 ROWS ONLY",
        expected: Route::Unsupported(&["FETCH"]),
    },
    Pattern {
        id: "metabase-count-by-day",
        tool: Tool::Metabase,
        shape: "date_trunc(\"day\", CAST AS timestamp), relative range on current_timestamp()",
        sql: "SELECT date_trunc(\"day\", CAST(\"PUBLIC\".\"ORDERS\".\"ORDERED_ON\" AS timestamp)) AS \"ORDERED_ON\", count(*) AS \"count\" FROM \"SALES\".\"PUBLIC\".\"ORDERS\" WHERE (\"PUBLIC\".\"ORDERS\".\"ORDERED_ON\" >= date_trunc(\"day\", CAST(dateadd(day, -30, CAST(current_timestamp() AS timestamp)) AS timestamp)) AND \"PUBLIC\".\"ORDERS\".\"ORDERED_ON\" < date_trunc(\"day\", CAST(current_timestamp() AS timestamp))) GROUP BY date_trunc(\"day\", CAST(\"PUBLIC\".\"ORDERS\".\"ORDERED_ON\" AS timestamp)) ORDER BY date_trunc(\"day\", CAST(\"PUBLIC\".\"ORDERS\".\"ORDERED_ON\" AS timestamp)) DESC",
        expected: Route::Unsupported(&[
            "function:CURRENT_TIMESTAMP()",
            "function:DATE_TRUNC(TIMESTAMP_NTZ(9))",
        ]),
    },
    Pattern {
        id: "metabase-bind-range",
        tool: Tool::Metabase,
        shape: "JDBC ? bind parameters for a date range",
        sql: "SELECT date_trunc(\"day\", CAST(\"SALES\".\"PUBLIC\".\"ORDERS\".\"CREATED_AT\" AS timestamp)) AS \"CREATED_AT\", count(*) AS \"count\" FROM \"SALES\".\"PUBLIC\".\"ORDERS\" WHERE (\"SALES\".\"PUBLIC\".\"ORDERS\".\"CREATED_AT\" >= ? AND \"SALES\".\"PUBLIC\".\"ORDERS\".\"CREATED_AT\" < ?) GROUP BY date_trunc(\"day\", CAST(\"SALES\".\"PUBLIC\".\"ORDERS\".\"CREATED_AT\" AS timestamp)) ORDER BY date_trunc(\"day\", CAST(\"SALES\".\"PUBLIC\".\"ORDERS\".\"CREATED_AT\" AS timestamp)) ASC",
        expected: Route::Unsupported(&["bind variable", "function:DATE_TRUNC(TIMESTAMP_NTZ(9))"]),
    },
    Pattern {
        id: "metabase-sum-by-category",
        tool: Tool::Metabase,
        shape: "fully qualified quoted columns, LIMIT 1048575",
        sql: "SELECT \"SALES\".\"PUBLIC\".\"ORDERS\".\"REGION\" AS \"REGION\", sum(\"SALES\".\"PUBLIC\".\"ORDERS\".\"AMOUNT\") AS \"sum\" FROM \"SALES\".\"PUBLIC\".\"ORDERS\" GROUP BY \"SALES\".\"PUBLIC\".\"ORDERS\".\"REGION\" ORDER BY \"SALES\".\"PUBLIC\".\"ORDERS\".\"REGION\" ASC LIMIT 1048575",
        expected: Route::Served,
    },
    Pattern {
        id: "metabase-month",
        tool: Tool::Metabase,
        shape: "date_trunc month on a DATE column",
        sql: "SELECT date_trunc(\"month\", \"SALES\".\"PUBLIC\".\"ORDERS\".\"ORDERED_ON\") AS \"ORDERED_ON\", sum(\"SALES\".\"PUBLIC\".\"ORDERS\".\"AMOUNT\") AS \"sum\" FROM \"SALES\".\"PUBLIC\".\"ORDERS\" GROUP BY date_trunc(\"month\", \"SALES\".\"PUBLIC\".\"ORDERS\".\"ORDERED_ON\") ORDER BY date_trunc(\"month\", \"SALES\".\"PUBLIC\".\"ORDERS\".\"ORDERED_ON\") ASC LIMIT 1048575",
        expected: Route::Unsupported(&["function:DATE_TRUNC(DATE)"]),
    },
    Pattern {
        id: "metabase-quarter",
        tool: Tool::Metabase,
        shape: "date_trunc quarter",
        sql: "SELECT date_trunc(\"quarter\", \"SALES\".\"PUBLIC\".\"ORDERS\".\"ORDERED_ON\") AS \"ORDERED_ON\", count(*) AS \"count\" FROM \"SALES\".\"PUBLIC\".\"ORDERS\" GROUP BY date_trunc(\"quarter\", \"SALES\".\"PUBLIC\".\"ORDERS\".\"ORDERED_ON\") ORDER BY date_trunc(\"quarter\", \"SALES\".\"PUBLIC\".\"ORDERS\".\"ORDERED_ON\") ASC LIMIT 1048575",
        expected: Route::Unsupported(&["function:DATE_TRUNC(DATE)"]),
    },
    Pattern {
        id: "metabase-binning",
        tool: Tool::Metabase,
        shape: "numeric binning FLOOR(x / w) * w",
        sql: "SELECT (floor((\"SALES\".\"PUBLIC\".\"ORDERS\".\"AMOUNT\" / 50.0)) * 50.0) AS \"AMOUNT\", count(*) AS \"count\" FROM \"SALES\".\"PUBLIC\".\"ORDERS\" GROUP BY (floor((\"SALES\".\"PUBLIC\".\"ORDERS\".\"AMOUNT\" / 50.0)) * 50.0) ORDER BY (floor((\"SALES\".\"PUBLIC\".\"ORDERS\".\"AMOUNT\" / 50.0)) * 50.0) ASC LIMIT 1048575",
        expected: Route::NotAllowlisted(&["fn:FLOOR(NUMBER(*,8))", "group(NUMBER(*,0))"]),
    },
    Pattern {
        id: "metabase-distinct-count",
        tool: Tool::Metabase,
        shape: "count(distinct)",
        sql: "SELECT count(distinct \"SALES\".\"PUBLIC\".\"ORDERS\".\"CUSTOMER_ID\") AS \"count\" FROM \"SALES\".\"PUBLIC\".\"ORDERS\" LIMIT 1048575",
        expected: Route::NotAllowlisted(&["fn:COUNT(DISTINCT NUMBER(*,0))"]),
    },
    Pattern {
        id: "metabase-source-subquery",
        tool: Tool::Metabase,
        shape: "nested \"source\" subquery",
        sql: "SELECT \"source\".\"REGION\" AS \"REGION\", count(*) AS \"count\" FROM (SELECT \"SALES\".\"PUBLIC\".\"ORDERS\".\"REGION\" AS \"REGION\", \"SALES\".\"PUBLIC\".\"ORDERS\".\"AMOUNT\" AS \"AMOUNT\" FROM \"SALES\".\"PUBLIC\".\"ORDERS\") AS \"source\" WHERE \"source\".\"AMOUNT\" > 10 GROUP BY \"source\".\"REGION\" ORDER BY \"source\".\"REGION\" ASC LIMIT 1048575",
        expected: Route::NotAllowlisted(&["from:derived"]),
    },
    Pattern {
        id: "metabase-contains",
        tool: Tool::Metabase,
        shape: "case-insensitive contains filter",
        sql: "SELECT \"SALES\".\"PUBLIC\".\"CUSTOMERS\".\"NAME\" AS \"NAME\" FROM \"SALES\".\"PUBLIC\".\"CUSTOMERS\" WHERE lower(\"SALES\".\"PUBLIC\".\"CUSTOMERS\".\"NAME\") LIKE '%acme%' ORDER BY \"SALES\".\"PUBLIC\".\"CUSTOMERS\".\"NAME\" ASC LIMIT 2000",
        expected: Route::NotAllowlisted(&["fn:LOWER(VARCHAR)"]),
    },
    Pattern {
        id: "metabase-row-preview",
        tool: Tool::Metabase,
        shape: "raw table preview, LIMIT 2000",
        sql: "SELECT \"SALES\".\"PUBLIC\".\"ORDERS\".\"ID\" AS \"ID\", \"SALES\".\"PUBLIC\".\"ORDERS\".\"REGION\" AS \"REGION\", \"SALES\".\"PUBLIC\".\"ORDERS\".\"AMOUNT\" AS \"AMOUNT\" FROM \"SALES\".\"PUBLIC\".\"ORDERS\" LIMIT 2000",
        expected: Route::Served,
    },
    Pattern {
        id: "metabase-cumulative-sum",
        tool: Tool::Metabase,
        shape: "cumulative sum window over grouped month",
        sql: "SELECT date_trunc(\"month\", \"SALES\".\"PUBLIC\".\"ORDERS\".\"ORDERED_ON\") AS \"ORDERED_ON\", sum(sum(\"SALES\".\"PUBLIC\".\"ORDERS\".\"AMOUNT\")) OVER (ORDER BY date_trunc(\"month\", \"SALES\".\"PUBLIC\".\"ORDERS\".\"ORDERED_ON\") ASC ROWS UNBOUNDED PRECEDING) AS \"sum\" FROM \"SALES\".\"PUBLIC\".\"ORDERS\" GROUP BY date_trunc(\"month\", \"SALES\".\"PUBLIC\".\"ORDERS\".\"ORDERED_ON\") ORDER BY date_trunc(\"month\", \"SALES\".\"PUBLIC\".\"ORDERS\".\"ORDERED_ON\") ASC LIMIT 1048575",
        expected: Route::Unsupported(&[
            "function:DATE_TRUNC(DATE)",
            "window that picks among ties:SUM",
        ]),
    },
    Pattern {
        id: "hex-chained-cte",
        tool: Tool::Hex,
        shape: "chained SQL cell compiled to a CTE, GROUP BY ALL",
        sql: "with dataframe_1 as (select region, amount, ordered_on from orders where status = 'complete') select region, sum(amount) as revenue from dataframe_1 group by all order by revenue desc",
        expected: Route::NotAllowlisted(&["from:cte"]),
    },
    Pattern {
        id: "hex-jinja-range",
        tool: Tool::Hex,
        shape: "Jinja-inlined date range literals",
        sql: "select region, sum(amount) as revenue from orders where ordered_on between '2026-01-01' and '2026-06-30' group by region order by region",
        expected: Route::Unsupported(&["op:BETWEEN(DATE,VARCHAR)"]),
    },
    Pattern {
        id: "hex-jinja-list",
        tool: Tool::Hex,
        shape: "Jinja-inlined multiselect IN list",
        sql: "select status, count(*) as orders from orders where region in ('WEST', 'EAST', 'NORTH') group by status order by status",
        expected: Route::NotAllowlisted(&["op:IN(VARCHAR,VARCHAR)"]),
    },
    Pattern {
        id: "hex-chart-month",
        tool: Tool::Hex,
        shape: "chart cell aggregation over a subquery",
        sql: "select date_trunc('month', ordered_on) as month, sum(amount) as revenue from (select ordered_on, amount from orders where region = 'WEST') group by 1 order by 1",
        expected: Route::NotAllowlisted(&["from:derived", "group(DATE)", "sort(DATE)"]),
    },
    Pattern {
        id: "hex-snowflake-functions",
        tool: Tool::Hex,
        shape: "IFF, ZEROIFNULL, DATEDIFF",
        sql: "select region, iff(sum(amount) > 100, 'large', 'small') as size, zeroifnull(sum(amount)) as revenue, datediff(day, min(ordered_on), max(ordered_on)) as span_days from orders group by region order by region",
        expected: Route::Unsupported(&["function:ZEROIFNULL(NUMBER(*,2))"]),
    },
    Pattern {
        id: "hex-dedupe-qualify",
        tool: Tool::Hex,
        shape: "QUALIFY latest row per key",
        sql: "select customer_id, id, amount from orders qualify row_number() over (partition by customer_id order by created_at desc) = 1 order by customer_id",
        expected: Route::Unsupported(&["window that picks among ties:ROW_NUMBER"]),
    },
    Pattern {
        id: "hex-pivot-operator",
        tool: Tool::Hex,
        shape: "PIVOT operator",
        sql: "select * from (select region, status, amount from orders) pivot (sum(amount) for region in ('WEST', 'EAST', 'NORTH')) as p order by status",
        expected: Route::Unsupported(&[
            "empty projection",
            "table function or other FROM item",
            "unresolved column:STATUS",
        ]),
    },
    Pattern {
        id: "hex-flatten",
        tool: Tool::Hex,
        shape: "LATERAL FLATTEN over a VARIANT array",
        sql: "select f.value::varchar as tag, count(*) as n from orders, lateral flatten(input => attrs:tags) f group by 1 order by 1",
        expected: Route::Unsupported(&[
            "table function or other FROM item",
            "unresolved column:F.VALUE",
        ]),
    },
    Pattern {
        id: "hex-percentiles",
        tool: Tool::Hex,
        shape: "MEDIAN, PERCENTILE_CONT, APPROX_COUNT_DISTINCT",
        sql: "select region, median(amount) as p50, percentile_cont(0.95) within group (order by amount) as p95, approx_count_distinct(customer_id) as customers from orders group by region order by region",
        expected: Route::Unsupported(&[
            "function:APPROX_COUNT_DISTINCT(NUMBER(*,0))",
            "function:MEDIAN(NUMBER(*,2))",
            "function:PERCENTILE_CONT",
        ]),
    },
    Pattern {
        id: "hex-union-all",
        tool: Tool::Hex,
        shape: "UNION ALL of two segments",
        sql: "select 'west' as segment, sum(amount) as revenue from orders where region = 'WEST' union all select 'rest', sum(amount) from orders where region <> 'WEST' order by segment",
        expected: Route::NotAllowlisted(&["op:<>(VARCHAR,VARCHAR)", "set:UNION ALL(NUMBER(*,2))"]),
    },
    Pattern {
        id: "embedded-tenant-kpi",
        tool: Tool::Embedded,
        shape: "per-tenant KPI tile, inlined tenant id",
        sql: "select count(*) as orders, sum(amount) as revenue from orders where tenant_id = 42",
        expected: Route::Served,
    },
    Pattern {
        id: "embedded-tenant-by-region",
        tool: Tool::Embedded,
        shape: "per-tenant bar chart",
        sql: "select region, sum(amount) as revenue from orders where tenant_id = 42 group by region order by region",
        expected: Route::Served,
    },
    Pattern {
        id: "embedded-tenant-monthly",
        tool: Tool::Embedded,
        shape: "per-tenant monthly trend",
        sql: "select date_trunc('month', ordered_on) as month, sum(amount) as revenue from orders where tenant_id = 42 group by 1 order by 1",
        expected: Route::NotAllowlisted(&["group(DATE)", "sort(DATE)"]),
    },
    Pattern {
        id: "embedded-tenant-top",
        tool: Tool::Embedded,
        shape: "per-tenant ranked table, RANK in QUALIFY",
        sql: "select customer_id, sum(amount) as revenue from orders where tenant_id = 42 group by customer_id qualify rank() over (order by sum(amount) desc) <= 10 order by revenue desc, customer_id",
        expected: Route::NotAllowlisted(&["group(NUMBER(*,0))", "op:<=(NUMBER(*,0),NUMBER(*,0))"]),
    },
    Pattern {
        id: "embedded-tenant-bind",
        tool: Tool::Embedded,
        shape: "per-tenant tile with a bind variable",
        sql: "select sum(amount) as revenue from orders where tenant_id = ?",
        expected: Route::Unsupported(&["bind variable"]),
    },
];

fn ident(s: &str) -> Ident {
    Ident(s.into())
}

fn col(name: &str, source_type: &str) -> ColumnDef {
    ColumnDef {
        name: ident(name),
        source_type: source_type.into(),
        collation: None,
        protected: false,
    }
}

fn table(catalog: &mut MemoryCatalog, name: &str, columns: Vec<ColumnDef>) {
    let path = ["SALES", "PUBLIC", name];
    catalog.insert(
        path,
        Lookup::Table(TableDef {
            table: TableRef {
                source: SourceId("ACME".into()),
                path: path.map(ident).to_vec(),
            },
            engine_relation: format!("sales_public_{}", name.to_lowercase()),
            columns,
        }),
    );
}

fn catalog() -> MemoryCatalog {
    let mut catalog = MemoryCatalog::default();
    table(
        &mut catalog,
        "ORDERS",
        vec![
            col("ID", "NUMBER(38,0)"),
            col("TENANT_ID", "NUMBER(38,0)"),
            col("CUSTOMER_ID", "NUMBER(38,0)"),
            col("REGION", "VARCHAR"),
            col("STATUS", "VARCHAR"),
            col("SEGMENT", "VARCHAR"),
            col("AMOUNT", "NUMBER(12,2)"),
            col("ORDERED_ON", "DATE"),
            col("CREATED_AT", "TIMESTAMP_NTZ(6)"),
            col("ATTRS", "VARIANT"),
        ],
    );
    table(
        &mut catalog,
        "CUSTOMERS",
        vec![
            col("ID", "NUMBER(38,0)"),
            col("TENANT_ID", "NUMBER(38,0)"),
            col("NAME", "VARCHAR"),
            col("SEGMENT", "VARCHAR"),
            col("COUNTRY", "VARCHAR"),
        ],
    );
    catalog
}

fn route(sql: &str) -> (Actual, String) {
    let session = Session::new(Some(ident("SALES")), Some(ident("PUBLIC")));
    let translation = translate(sql, &session, &catalog());
    let refusals = match Allowlist::shipped().admit(&translation) {
        Ok(_) => return (Actual::Served, "served".into()),
        Err(refusals) => refusals,
    };
    let rendered = refusals
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(" | ");
    let (mut unsupported, mut missing, mut other) = (Vec::new(), Vec::new(), Vec::new());
    for refusal in refusals {
        match refusal {
            Refusal::Unsupported(what) => unsupported.push(what),
            Refusal::NotAllowlisted(construct) => missing.push(construct.0),
            Refusal::PolicyColumn(column) => other.push(format!("{column:?}")),
        }
    }
    for list in [&mut unsupported, &mut missing, &mut other] {
        list.sort();
        list.dedup();
    }
    let actual = match (unsupported.is_empty(), missing.is_empty(), other.is_empty()) {
        (false, true, true) => Actual::Unsupported(unsupported),
        (true, false, true) => Actual::NotAllowlisted(missing),
        _ => Actual::Mixed(
            unsupported
                .into_iter()
                .chain(missing)
                .chain(other)
                .collect(),
        ),
    };
    (actual, rendered)
}

/// Each pattern's route is pinned so a translator or allowlist change that moves a BI shape
/// between the mirror and Snowflake shows up here as an explicit update to this matrix.
#[test]
fn every_bi_pattern_routes_as_the_matrix_records() {
    let moved: Vec<String> = PATTERNS
        .iter()
        .filter_map(|p| {
            let (actual, rendered) = route(p.sql);
            (actual != p.expected.actual()).then(|| {
                format!(
                    "{} ({:?}, {}):\n  recorded: {:?}\n  now:      {actual:?}\n  reasons:  {rendered}",
                    p.id, p.tool, p.shape, p.expected
                )
            })
        })
        .collect();
    assert!(moved.is_empty(), "{}", moved.join("\n"));
}

#[test]
fn pattern_ids_are_unique_and_every_tool_is_covered() {
    let mut ids: Vec<&str> = PATTERNS.iter().map(|p| p.id).collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), PATTERNS.len());
    for tool in [
        Tool::Sigma,
        Tool::Looker,
        Tool::Metabase,
        Tool::Hex,
        Tool::Embedded,
    ] {
        assert!(PATTERNS.iter().any(|p| p.tool == tool), "{tool:?}");
    }
}
