use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::json;
use superheavy_core::selection::Family;
use superheavy_core::{Ident, SourceId, TableRef};

use crate::access_log::{
    POLICY_REFERENCES, TAG_REFERENCES, TIMESTAMP, WRITES, first_row, fixed, malformed, number,
    optional_json, parse_table_name, text,
};
use crate::constructs::unsupported_constructs;
use crate::{Client, Error};

/// The period the cost logs are read over. It ends at the start of the newest hour that the
/// attribution, query and access histories all cover and that is at least [LAG_HOURS] old,
/// because those views lag the queries they record, and starts no earlier than the account's
/// first metered hour.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Lookback {
    pub from: String,
    pub to: String,
    pub days: f64,
}

/// Snowflake documents lags of up to 6 hours for the attributed-compute columns of
/// WAREHOUSE_METERING_HISTORY and up to 8 hours for QUERY_ATTRIBUTION_HISTORY.
pub const LAG_HOURS: u32 = 8;

/// Compute and cloud-services credits one warehouse metered over the lookback.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WarehouseCredits {
    pub warehouse: String,
    pub compute: f64,
    /// Compute Snowflake attributes to the warehouse's queries; the rest is its idle time. None
    /// where Snowflake reports no attribution, such as adaptive warehouses.
    pub attributed_compute: Option<f64>,
    pub cloud_services: f64,
}

/// Credits the account used on one UTC day of the lookback, before the cloud-services
/// adjustment.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DayCredits {
    pub day: String,
    pub warehouse_compute: f64,
    /// Compute of every other service, such as serverless tasks and automatic clustering.
    pub other_compute: f64,
    pub cloud_services: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Metering {
    pub warehouses: Vec<WarehouseCredits>,
    pub days: Vec<DayCredits>,
}

/// Queries grouped by who ran them and whether they were reads.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QueryGroup {
    pub role: String,
    pub user: String,
    /// The client application, when the session log is readable.
    pub tool: Option<String>,
    /// The queries are successful SELECTs that ran on a warehouse.
    pub read: bool,
    pub queries: u64,
    /// Warehouse credits attributed to the queries, which leave out idle time.
    pub compute: f64,
    pub cloud_services: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Workload {
    pub groups: Vec<QueryGroup>,
    /// Warehouse credits attributed to the queries that ran on each warehouse.
    pub attributed_by_warehouse: BTreeMap<String, f64>,
    /// Successful SELECTs answered without a warehouse, from the result cache or metadata.
    pub warehouse_free_reads: u64,
    /// Whether the session log was readable, so that reads carry their client application.
    pub tools_visible: bool,
}

/// Why a family of reads cannot move off Snowflake whatever is mirrored.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Exclusion {
    /// A read of the family touched data under a row or column policy.
    Policy,
    /// The family reads an object that is not a base table, such as a view.
    NotBaseTable(String),
    /// Some reads of the family have no access-history lineage.
    NoLineage(u64),
    /// The family uses a construct outside the conservative allowlist.
    Construct(String),
}

/// Reads with one parameterised hash over one set of base objects that ran on a warehouse.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ReadFamily {
    /// Credits are the warehouse credits attributed to the reads; nothing is unsupported and no
    /// predicates are read.
    pub family: Family,
    pub cloud_services: f64,
    pub exclusions: Vec<Exclusion>,
}

/// One stretch during which a warehouse cluster ran queries of one class back to back.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Busy {
    pub warehouse: String,
    pub cluster: u32,
    /// The queries are successful SELECTs of one of the served hashes.
    pub served: bool,
    pub start_ms: i64,
    pub end_ms: i64,
    /// Standard credits per hour of the largest size that ran in the stretch.
    pub credits_per_hour: f64,
    pub warehouse_type: String,
    /// Queries of the stretch ran at more than one size.
    pub resized: bool,
}

/// A warehouse as SHOW WAREHOUSES lists it to the session's role.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WarehouseSettings {
    pub name: String,
    /// None when the warehouse never suspends.
    pub auto_suspend_seconds: Option<u64>,
}

/// The lookback of up to DAYS days that ends where the logs end.
pub async fn lookback(client: &Client, days: u32) -> Result<Lookback, Error> {
    let days = days.to_string();
    let rows = client.query(&lookback_sql(), &[&days, &days]).await?;
    let [from, to, seconds] = first_row(&rows, "lookback")?;
    Ok(Lookback {
        from: text(from, "lookback start")?,
        to: text(to, "lookback end")?,
        days: number::<f64>(seconds, "lookback seconds")? / 86_400.0,
    })
}

fn lookback_sql() -> String {
    format!(
        "select to_varchar(f, {TIMESTAMP}), to_varchar(t, {TIMESTAMP}), datediff(second, f, t) \
         from (select least(greatest(iff(w.s = date_trunc(day, w.s), w.s, \
                   dateadd(day, 1, date_trunc(day, w.s))), coalesce(m.first, w.t)), w.t) as f, w.t \
         from (select c.t, dateadd(day, -(?::int), c.t) as s \
         from (select date_trunc(hour, least( \
             dateadd(hour, -{LAG_HOURS}, current_timestamp()), \
             coalesce((select max(start_time) from snowflake.account_usage.query_attribution_history \
              where start_time > dateadd(day, -3, current_timestamp())), current_timestamp()), \
             coalesce((select max(start_time) from snowflake.account_usage.query_history \
              where start_time > dateadd(day, -3, current_timestamp())), current_timestamp()), \
             coalesce((select max(query_start_time) from snowflake.account_usage.access_history \
              where query_start_time > dateadd(day, -3, current_timestamp())), current_timestamp()) \
             )) as t) c) w, \
         (select min(start_time) as first from snowflake.account_usage.metering_history \
          where start_time >= dateadd(day, -(?::int) - 4, current_timestamp())) m)"
    )
}

/// Metered credits over the lookback, by warehouse and by day.
pub async fn metering(client: &Client, lookback: &Lookback) -> Result<Metering, Error> {
    let bounds = [lookback.from.as_str(), lookback.to.as_str()];
    let mut warehouses = Vec::new();
    for row in &client.query(WAREHOUSE_METERING, &bounds).await? {
        let [warehouse, compute, attributed, cloud] = fixed::<4>(row, "warehouse metering")?;
        warehouses.push(WarehouseCredits {
            warehouse: text(warehouse, "warehouse_name")?,
            compute: number(compute, "credits_used_compute")?,
            attributed_compute: attributed
                .as_ref()
                .map(|_| number(attributed, "credits_attributed_compute_queries"))
                .transpose()?,
            cloud_services: number(cloud, "credits_used_cloud_services")?,
        });
    }
    let mut days = Vec::new();
    for row in &client.query(DAILY_METERING, &bounds).await? {
        let [day, warehouse_compute, other_compute, cloud] = fixed::<4>(row, "daily metering")?;
        days.push(DayCredits {
            day: text(day, "day")?,
            warehouse_compute: number(warehouse_compute, "warehouse compute")?,
            other_compute: number(other_compute, "other compute")?,
            cloud_services: number(cloud, "cloud services")?,
        });
    }
    Ok(Metering { warehouses, days })
}

/// Every query of the lookback, grouped. Groups carry the client application when the role can
/// read the session log; otherwise they are grouped by role and user only.
pub async fn workload(client: &Client, lookback: &Lookback) -> Result<Workload, Error> {
    let bounds = [lookback.from.as_str(), lookback.to.as_str()];
    let bindings = [bounds, bounds].concat();
    let with_tools = groups_sql(SESSIONS_JOIN, SESSIONS_TOOL);
    let (rows, tools_visible) = match client.query(&with_tools, &bindings).await {
        Ok(rows) => (rows, true),
        Err(Error::Statement { .. }) => (
            client
                .query(&groups_sql("", "null::string"), &bindings)
                .await?,
            false,
        ),
        Err(e) => return Err(e),
    };
    let mut groups = Vec::new();
    for row in &rows {
        let [role, user, tool, read, queries, compute, cloud] = fixed::<7>(row, "query groups")?;
        groups.push(QueryGroup {
            role: role.clone().unwrap_or_default(),
            user: user.clone().unwrap_or_default(),
            tool: tool.clone().filter(|t| !t.is_empty()),
            read: text(read, "read")? == "1",
            queries: number(queries, "queries")?,
            compute: number(compute, "attributed compute")?,
            cloud_services: number(cloud, "cloud services")?,
        });
    }
    let mut attributed_by_warehouse = BTreeMap::new();
    for row in &client.query(ATTRIBUTED_BY_WAREHOUSE, &bounds).await? {
        let [warehouse, credits] = fixed::<2>(row, "attributed by warehouse")?;
        attributed_by_warehouse.insert(
            text(warehouse, "warehouse_name")?,
            number(credits, "attributed compute")?,
        );
    }
    let free = client.query(WAREHOUSE_FREE_READS, &bounds).await?;
    let [free] = first_row(&free, "warehouse-free reads")?;
    Ok(Workload {
        groups,
        attributed_by_warehouse,
        warehouse_free_reads: number(free, "warehouse-free reads")?,
        tools_visible,
    })
}

fn groups_sql(join: &str, tool: &str) -> String {
    format!(
        "with qh as (select query_id, session_id, role_name, user_name, credits_used_cloud_services, \
                 iff(query_type = 'SELECT' and execution_status = 'SUCCESS' \
                     and cluster_number is not null, 1, 0) as is_read \
             from snowflake.account_usage.query_history \
             where start_time >= ?::timestamp_tz and start_time < ?::timestamp_tz), \
         qa as (select query_id, sum(credits_attributed_compute) as credits \
             from snowflake.account_usage.query_attribution_history \
             where start_time >= ?::timestamp_tz and start_time < ?::timestamp_tz group by query_id) \
         select qh.role_name, qh.user_name, {tool}, qh.is_read, count(*), \
                sum(coalesce(qa.credits, 0)), sum(qh.credits_used_cloud_services) \
         from qh left join qa on qa.query_id = qh.query_id {join} group by 1, 2, 3, 4"
    )
}

/// The families of reads that ran on a warehouse over the lookback. The query text of one read
/// per family is checked against the construct allowlist in memory and then dropped; only the
/// names of the constructs outside it are kept.
pub async fn read_families(
    client: &Client,
    source: &SourceId,
    lookback: &Lookback,
) -> Result<Vec<ReadFamily>, Error> {
    let bounds = [lookback.from.as_str(), lookback.to.as_str()];
    let rows = client
        .query(FAMILIES, &[bounds, bounds, bounds, bounds].concat())
        .await?;
    let mut families = Vec::new();
    let mut missing_lineage: BTreeMap<String, u64> = BTreeMap::new();
    for row in &rows {
        let [
            hash,
            objects,
            queries,
            compute,
            cloud,
            sample,
            indirect,
            policies,
            missing,
        ] = fixed::<9>(row, "families")?;
        let hash = text(hash, "query_parameterized_hash")?;
        let mut tables = BTreeSet::new();
        let mut exclusions = BTreeSet::new();
        for object in optional_json::<Vec<String>>(objects, "objects")? {
            let Some((domain, name)) = object.split_once('|') else {
                return Err(malformed("objects", &object));
            };
            if domain != "Table" {
                exclusions.insert(Exclusion::NotBaseTable(domain.to_lowercase()));
            }
            tables.insert(parse_table_name(source, name)?);
        }
        for object in optional_json::<Vec<String>>(indirect, "direct objects")? {
            exclusions.insert(Exclusion::NotBaseTable(object));
        }
        if number::<u64>(policies, "policies")? > 0 {
            exclusions.insert(Exclusion::Policy);
        }
        *missing_lineage.entry(hash.clone()).or_default() += number::<u64>(missing, "missing")?;
        if let Some(sql) = sample.as_deref() {
            exclusions.extend(
                unsupported_constructs(sql)
                    .into_iter()
                    .map(Exclusion::Construct),
            );
        }
        families.push(ReadFamily {
            family: Family {
                id: hash,
                tables,
                queries: number(queries, "queries")?,
                credits: number(compute, "compute credits")?,
                predicates: Vec::new(),
                unsupported: Vec::new(),
            },
            cloud_services: number(cloud, "cloud services credits")?,
            exclusions: exclusions.into_iter().collect(),
        });
    }
    for family in &mut families {
        if let Some(&missing) = missing_lineage.get(&family.family.id).filter(|m| **m > 0) {
            family.exclusions.push(Exclusion::NoLineage(missing));
        }
    }
    families.sort_by(|a, b| {
        a.family
            .id
            .cmp(&b.family.id)
            .then(a.family.tables.cmp(&b.family.tables))
    });
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    for family in &mut families {
        let count = seen.entry(family.family.id.clone()).or_default();
        *count += 1;
        if *count > 1 {
            family.family.id = format!("{}-{count}", family.family.id);
        }
    }
    Ok(families)
}

/// Queries that modified each table over the lookback.
pub async fn table_writes(
    client: &Client,
    source: &SourceId,
    lookback: &Lookback,
) -> Result<BTreeMap<TableRef, u64>, Error> {
    let mut writes = BTreeMap::new();
    for row in &client
        .query(WRITES, &[lookback.from.as_str(), lookback.to.as_str()])
        .await?
    {
        let [name, count] = fixed::<2>(row, "writes")?;
        writes.insert(
            parse_table_name(source, &text(name, "objectName")?)?,
            number(count, "writes")?,
        );
    }
    Ok(writes)
}

/// The active bytes of each of TABLES that still exists. A table the storage metrics do not
/// list is left out.
pub async fn table_bytes(
    client: &Client,
    tables: &BTreeSet<TableRef>,
) -> Result<BTreeMap<TableRef, u64>, Error> {
    let names: Vec<Vec<&str>> = tables
        .iter()
        .map(|t| t.path.iter().map(|i| i.0.as_str()).collect())
        .filter(|path: &Vec<&str>| path.len() == 3)
        .collect();
    let wanted = json!(names).to_string();
    let mut bytes = BTreeMap::new();
    for source in tables.iter().map(|t| &t.source).collect::<BTreeSet<_>>() {
        for row in &client.query(TABLE_BYTES, &[&wanted]).await? {
            let [database, schema, name, active] = fixed::<4>(row, "table bytes")?;
            let table = TableRef {
                source: source.clone(),
                path: vec![
                    Ident(text(database, "table_catalog")?),
                    Ident(text(schema, "table_schema")?),
                    Ident(text(name, "table_name")?),
                ],
            };
            if tables.contains(&table) {
                bytes.insert(table, number(active, "active_bytes")?);
            }
        }
    }
    Ok(bytes)
}

/// The stretches during which each warehouse cluster was busy over the lookback, with
/// overlapping queries of one class merged. A query is in the served class when it is a
/// successful SELECT whose parameterised hash is one of SERVED.
pub async fn busy(
    client: &Client,
    lookback: &Lookback,
    served: &BTreeSet<String>,
) -> Result<Vec<Busy>, Error> {
    let served = json!(served).to_string();
    let rows = client
        .query(BUSY, &[&served, &lookback.from, &lookback.to])
        .await?;
    let mut busy = Vec::with_capacity(rows.len());
    for row in &rows {
        let [
            warehouse,
            cluster,
            class,
            start,
            end,
            credits,
            kind,
            smallest,
        ] = fixed::<8>(row, "busy")?;
        let credits_per_hour: f64 = number(credits, "credits per hour")?;
        busy.push(Busy {
            warehouse: text(warehouse, "warehouse_name")?,
            cluster: number(cluster, "cluster_number")?,
            served: text(class, "class")? == "1",
            start_ms: number(start, "start")?,
            end_ms: number(end, "end")?,
            credits_per_hour,
            warehouse_type: kind.clone().unwrap_or_default(),
            resized: number::<f64>(smallest, "smallest credits per hour")? != credits_per_hour,
        });
    }
    Ok(busy)
}

/// The warehouses Snowflake recorded a resize of, in size or in clusters, over the lookback.
pub async fn resized_warehouses(
    client: &Client,
    lookback: &Lookback,
) -> Result<BTreeSet<String>, Error> {
    let rows = client
        .query(RESIZED_WAREHOUSES, &[&lookback.from, &lookback.to])
        .await?;
    rows.iter()
        .map(|row| text(&fixed::<1>(row, "resized warehouses")?[0], "warehouse_name"))
        .collect()
}

/// The warehouses SHOW WAREHOUSES lists to the session's role, with their AUTO_SUSPEND.
pub async fn visible_warehouses(client: &Client) -> Result<Vec<WarehouseSettings>, Error> {
    let rows = client.query(SHOW_WAREHOUSES, &[]).await?;
    let mut warehouses = Vec::new();
    for row in &rows {
        let [name, auto_suspend] = fixed::<2>(row, "warehouses")?;
        warehouses.push(WarehouseSettings {
            name: text(name, "name")?,
            auto_suspend_seconds: match auto_suspend.as_deref() {
                None | Some("null") | Some("0") | Some("") => None,
                Some(_) => Some(number(auto_suspend, "auto_suspend")?),
            },
        });
    }
    Ok(warehouses)
}

/// Every statement the estimate runs and what it feeds, so a reader can rerun the SQL behind
/// each number. Unless a statement says otherwise, its placeholders bind the lookback's start
/// and end, in that order, once per pair.
pub fn statements() -> Vec<(&'static str, String)> {
    vec![
        (
            "Account",
            "select current_organization_name() || '-' || current_account_name()".into(),
        ),
        ("Region", "select current_region()".into()),
        (
            "Lookback; both placeholders bind the number of days",
            lookback_sql(),
        ),
        (
            "Spend and idle time by warehouse (idle = compute minus attributed compute)",
            WAREHOUSE_METERING.trim().into(),
        ),
        (
            "Spend by day, other services and the cloud-services allowance",
            DAILY_METERING.trim().into(),
        ),
        (
            "Spend by role, user and client tool; read spend (without SECURITY_VIEWER the join is left out)",
            groups_sql(SESSIONS_JOIN, SESSIONS_TOOL),
        ),
        (
            "Attributed compute by warehouse",
            ATTRIBUTED_BY_WAREHOUSE.trim().into(),
        ),
        (
            "Reads answered without a warehouse",
            WAREHOUSE_FREE_READS.trim().into(),
        ),
        (
            "Read families and eligibility; the query text is checked in memory and dropped",
            FAMILIES.trim().into(),
        ),
        (
            "Table sizes; the placeholder binds a JSON array of [database, schema, table]",
            TABLE_BYTES.trim().into(),
        ),
        ("Writes per table, for sync cost", WRITES.trim().into()),
        (
            "Row and column policies; no placeholders",
            POLICY_REFERENCES.trim().into(),
        ),
        (
            "Policies set through tags; no placeholders",
            TAG_REFERENCES.trim().into(),
        ),
        (
            "Busy stretches for the uptime replay; the first placeholder binds a JSON array of served hashes",
            BUSY.trim().into(),
        ),
        (
            "Warehouses resized during the lookback, which the replay does not estimate",
            RESIZED_WAREHOUSES.trim().into(),
        ),
        (
            "AUTO_SUSPEND of the warehouses the role can see",
            SHOW_WAREHOUSES.into(),
        ),
    ]
}

/// The region of the account, such as AWS_US_EAST_1.
pub async fn region(client: &Client) -> Result<String, Error> {
    let rows = client.query("select current_region()", &[]).await?;
    let [region] = first_row(&rows, "region")?;
    text(region, "current_region")
}

const SESSIONS_JOIN: &str = "left join (select session_id, \
     coalesce(nullif(try_parse_json(client_environment):\"APPLICATION\"::string, ''), \
     split_part(client_application_id, ' ', 1)) as tool \
     from snowflake.account_usage.sessions) t on t.session_id = qh.session_id";
const SESSIONS_TOOL: &str = r#"iff(regexp_like(t.tool, '.*[/\\\\].*'), regexp_replace(regexp_replace(t.tool, '^.*[/\\\\]', ''), '[0-9]+', '#'), t.tool)"#;
const SHOW_WAREHOUSES: &str = r#"show warehouses ->> select "name", "auto_suspend" from $1"#;

const WAREHOUSE_METERING: &str = r#"
select warehouse_name, sum(credits_used_compute),
       sum(credits_attributed_compute_queries), sum(credits_used_cloud_services)
from snowflake.account_usage.warehouse_metering_history
where start_time >= ?::timestamp_tz and start_time < ?::timestamp_tz
group by 1
"#;

const DAILY_METERING: &str = r#"
select to_varchar(to_date(start_time), 'YYYY-MM-DD'),
       sum(iff(service_type = 'WAREHOUSE_METERING', credits_used_compute, 0)),
       sum(iff(service_type = 'WAREHOUSE_METERING', 0, credits_used_compute)),
       sum(credits_used_cloud_services)
from snowflake.account_usage.metering_history
where start_time >= ?::timestamp_tz and start_time < ?::timestamp_tz
group by 1
order by 1
"#;

const ATTRIBUTED_BY_WAREHOUSE: &str = r#"
select warehouse_name, sum(credits_attributed_compute)
from snowflake.account_usage.query_attribution_history
where start_time >= ?::timestamp_tz and start_time < ?::timestamp_tz
group by 1
"#;

const WAREHOUSE_FREE_READS: &str = r#"
select count(*) from snowflake.account_usage.query_history
where start_time >= ?::timestamp_tz and start_time < ?::timestamp_tz
  and query_type = 'SELECT' and execution_status = 'SUCCESS' and cluster_number is null
"#;

const FAMILIES: &str = r#"
with ah as (
    select ah.query_id,
           array_sort(array_agg(distinct obj.value:"objectDomain"::string || '|' || obj.value:"objectName"::string)) as objects
    from snowflake.account_usage.access_history ah,
         lateral flatten(ah.base_objects_accessed) obj
    where ah.query_start_time >= ?::timestamp_tz and ah.query_start_time < ?::timestamp_tz
      and array_size(ah.objects_modified) = 0
    group by ah.query_id
), da as (
    select ah.query_id,
           array_agg(distinct iff(lower(d.value:"objectDomain"::string) = 'table', null,
               coalesce(lower(d.value:"objectDomain"::string), 'object of unknown kind'))) as indirect,
           max(iff(array_size(ah.policies_referenced) > 0, 1, 0)) as policies
    from snowflake.account_usage.access_history ah,
         lateral flatten(ah.direct_objects_accessed, outer => true) d
    where ah.query_start_time >= ?::timestamp_tz and ah.query_start_time < ?::timestamp_tz
      and array_size(ah.objects_modified) = 0
    group by ah.query_id
), qh as (
    select query_id, query_parameterized_hash, query_text, credits_used_cloud_services
    from snowflake.account_usage.query_history
    where start_time >= ?::timestamp_tz and start_time < ?::timestamp_tz
      and execution_status = 'SUCCESS' and query_type = 'SELECT' and cluster_number is not null
), qa as (
    select query_id, sum(credits_attributed_compute) as credits
    from snowflake.account_usage.query_attribution_history
    where start_time >= ?::timestamp_tz and start_time < ?::timestamp_tz
    group by query_id
)
select qh.query_parameterized_hash, to_json(ah.objects), count(*), sum(coalesce(qa.credits, 0)),
       sum(qh.credits_used_cloud_services), any_value(qh.query_text),
       to_json(array_union_agg(da.indirect)), max(coalesce(da.policies, 0)),
       count_if(ah.query_id is null)
from qh
left join ah on ah.query_id = qh.query_id
left join da on da.query_id = qh.query_id
left join qa on qa.query_id = qh.query_id
group by 1, 2
"#;

const TABLE_BYTES: &str = r#"
select m.table_catalog, m.table_schema, m.table_name, sum(m.active_bytes)
from snowflake.account_usage.table_storage_metrics m
join table(flatten(parse_json(?))) w
  on w.value[0]::string = m.table_catalog and w.value[1]::string = m.table_schema
 and w.value[2]::string = m.table_name
where not m.deleted and m.table_dropped is null
group by 1, 2, 3
"#;

const RESIZED_WAREHOUSES: &str = r#"
select distinct warehouse_name
from snowflake.account_usage.warehouse_events_history
where timestamp >= ?::timestamp_tz and timestamp < ?::timestamp_tz
  and event_name in ('RESIZE_WAREHOUSE', 'RESIZE_CLUSTER') and warehouse_name is not null
"#;

const BUSY: &str = r#"
with q as (
    select warehouse_name as w, cluster_number as c,
           iff(query_type = 'SELECT' and execution_status = 'SUCCESS'
               and array_contains(query_parameterized_hash::variant, parse_json(?)), 1, 0) as e,
           date_part(epoch_millisecond, start_time) as s,
           date_part(epoch_millisecond, end_time) as en,
           decode(warehouse_size, 'X-Small', 1, 'Small', 2, 'Medium', 4, 'Large', 8,
                  'X-Large', 16, '2X-Large', 32, '3X-Large', 64, '4X-Large', 128,
                  '5X-Large', 256, '6X-Large', 512, 1) as k,
           warehouse_type as t
    from snowflake.account_usage.query_history
    where start_time >= ?::timestamp_tz and start_time < ?::timestamp_tz
      and warehouse_name is not null and cluster_number is not null and end_time > start_time
), m as (
    select *, max(en) over (partition by w, c, e order by s, en
                            rows between unbounded preceding and 1 preceding) as p
    from q
), g as (
    select *, sum(iff(p is null or s > p, 1, 0)) over (partition by w, c, e order by s, en
                                                       rows unbounded preceding) as i
    from m
)
select w, c, e, min(s), max(en), max(k), any_value(t), min(k)
from g
group by w, c, e, i
"#;
