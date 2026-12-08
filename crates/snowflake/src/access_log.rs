use std::collections::{BTreeMap, BTreeSet};

use superheavy_core::selection::{Family, Policy};
use superheavy_core::{Ident, Ineligible, SourceId, TableRef};

use crate::predicates::{BaseColumns, predicate_columns};
use crate::{Client, Error};

const SHOW_PAGE: usize = 10_000;
const SCHEMA_DROPPED: &str = "002043";
const DOES_NOT_EXIST: &str = "002003";
pub(crate) const TIMESTAMP: &str = r#"'YYYY-MM-DD"T"HH24:MI:SS.FF3TZH:TZM'"#;

/// The period the access logs were read over. It ends at the newest entry both the access
/// history and the query history hold, because both lag the queries they record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Window {
    pub from: String,
    pub to: String,
    pub days: u32,
}

#[derive(Clone, Debug, PartialEq)]
pub struct UsageLog {
    pub window: Window,
    /// Successful SELECTs grouped by parameterised hash and the base objects they read.
    pub families: Vec<Family>,
    /// Reads in the families with no attributed compute credits: queries of about 100 ms or
    /// less, and queries newer than the attribution history.
    pub unattributed_queries: u64,
    /// Queries that modified each table.
    pub writes: BTreeMap<TableRef, u64>,
    /// Base objects that are not tables, such as table functions, with the kind the log gives.
    pub other_objects: BTreeMap<TableRef, String>,
}

/// What SHOW TABLES returned for a set of wanted tables.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Listing {
    pub tables: BTreeMap<TableRef, ListedTable>,
    /// Wanted tables in a database whose SHOW TABLES failed for a reason other than the
    /// database being gone, so whether they still exist is unknown.
    pub unread: BTreeSet<TableRef>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ListedTable {
    pub table: TableRef,
    /// Changes when the table is recreated under the same name.
    pub created_on: String,
    pub rows: u64,
    pub bytes: u64,
    pub retention_days: u32,
    pub ineligible: Vec<Ineligible>,
}

/// The row and column policies of the account, read from POLICY_REFERENCES and, for policies
/// attached to tags, TAG_REFERENCES.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Policies {
    by_prefix: BTreeMap<Vec<String>, BTreeSet<String>>,
}

impl Policies {
    /// The policies that apply to TABLE directly, through its columns, or through a tag on the
    /// table, its columns, its schema or its database.
    pub fn of(&self, table: &TableRef) -> Policy {
        let names: BTreeSet<&String> = self
            .by_prefix
            .iter()
            .filter(|(prefix, _)| {
                prefix.len() <= table.path.len()
                    && prefix
                        .iter()
                        .zip(&table.path)
                        .all(|(p, ident)| *p == ident.0)
            })
            .flat_map(|(_, names)| names)
            .collect();
        if names.is_empty() {
            Policy::None
        } else {
            Policy::Protected(names.into_iter().cloned().collect())
        }
    }
}

/// Reads the reads and writes of the SECONDS before the logs' newest entries. The window's
/// `days` counts the whole days in it.
pub async fn read_usage(
    client: &Client,
    source: &SourceId,
    seconds: u64,
) -> Result<UsageLog, Error> {
    let window_sql = format!(
        "select to_varchar(dateadd(second, -(?::int), w.t), {TIMESTAMP}), to_varchar(w.t, {TIMESTAMP}) \
         from (select coalesce(least( \
             (select max(query_start_time) from snowflake.account_usage.access_history \
              where query_start_time > dateadd(day, -2, current_timestamp())), \
             (select max(start_time) from snowflake.account_usage.query_history \
              where start_time > dateadd(day, -2, current_timestamp()))), \
             current_timestamp()) as t) w"
    );
    let rows = client.query(&window_sql, &[&seconds.to_string()]).await?;
    let [from, to] = first_row(&rows, &window_sql)?;
    let window = Window {
        from: text(from, "window start")?,
        to: text(to, "window end")?,
        days: u32::try_from(seconds / 86_400).unwrap_or(u32::MAX),
    };
    let bounds = [window.from.as_str(), window.to.as_str()];

    let family_rows = client
        .query(FAMILIES, &[bounds, bounds, bounds, bounds].concat())
        .await?;
    let Families {
        families,
        other_objects,
        unattributed_queries,
    } = families(&family_rows, source)?;

    let mut writes = BTreeMap::new();
    for row in &client.query(WRITES, &bounds).await? {
        let [name, count] = fixed::<2>(row, "writes")?;
        writes.insert(
            parse_table_name(source, &text(name, "objectName")?)?,
            number(count, "writes")?,
        );
    }

    Ok(UsageLog {
        window,
        families,
        unattributed_queries,
        writes,
        other_objects,
    })
}

struct Families {
    families: Vec<Family>,
    other_objects: BTreeMap<TableRef, String>,
    unattributed_queries: u64,
}

fn families(rows: &[Vec<Option<String>>], source: &SourceId) -> Result<Families, Error> {
    let mut keyed = Vec::new();
    let mut other_objects = BTreeMap::new();
    let mut unattributed_queries = 0;
    let mut missing_lineage: BTreeMap<String, u64> = BTreeMap::new();
    for row in rows {
        let [
            hash,
            objects,
            columns,
            queries,
            unattributed,
            compute,
            cloud,
            sample,
            indirect,
            policies,
            missing,
        ] = fixed::<11>(row, "families")?;
        let hash = text(hash, "query_parameterized_hash")?;
        let mut base = BaseColumns::new();
        for object in optional_json::<Vec<String>>(objects, "objects")? {
            let Some((domain, name)) = object.split_once('|') else {
                return Err(malformed("objects", &object));
            };
            let table = parse_table_name(source, name)?;
            if domain != "Table" {
                other_objects.insert(table.clone(), domain.to_string());
            }
            base.entry(table).or_default();
        }
        for [name, column] in optional_json::<Vec<[String; 2]>>(columns, "columns")? {
            let table = parse_table_name(source, &name)?;
            base.entry(table).or_default().insert(column);
        }
        unattributed_queries += number::<u64>(unattributed, "unattributed")?;
        *missing_lineage.entry(hash.clone()).or_default() += number::<u64>(missing, "missing")?;
        let mut unsupported: Vec<String> =
            optional_json::<Vec<String>>(indirect, "direct objects")?
                .into_iter()
                .map(|object| format!("reads {object} directly"))
                .collect();
        if number::<u64>(policies, "policies")? > 0 {
            unsupported.push("reads data under a row or column policy".into());
        }
        let predicates = sample
            .as_deref()
            .map(|sql| predicate_columns(sql, &base))
            .unwrap_or_default();
        keyed.push(Family {
            id: hash,
            tables: base.into_keys().collect(),
            queries: number(queries, "queries")?,
            credits: number::<f64>(compute, "compute credits")?
                + number::<f64>(cloud, "cloud services credits")?,
            predicates,
            unsupported,
        });
    }
    for family in &mut keyed {
        if let Some(&missing) = missing_lineage.get(&family.id).filter(|m| **m > 0) {
            family.unsupported.push(format!(
                "{missing} reads of this shape have no access-history lineage"
            ));
        }
    }
    Ok(Families {
        families: unique_ids(keyed),
        other_objects,
        unattributed_queries,
    })
}

/// A table the role cannot list, or that no longer exists, is left out of `tables`; a table
/// whose database could not be listed is in `unread` instead.
pub async fn list_tables(client: &Client, tables: &BTreeSet<TableRef>) -> Result<Listing, Error> {
    let mut database_kinds = BTreeMap::new();
    for row in &client
        .query(r#"show databases ->> select "name", "kind" from $1"#, &[])
        .await?
    {
        let [name, kind] = fixed::<2>(row, "databases")?;
        database_kinds.insert(text(name, "name")?, text(kind, "kind")?);
    }

    let mut databases: BTreeMap<(&SourceId, &str), BTreeSet<(&str, &str)>> = BTreeMap::new();
    for table in tables {
        if let [database, schema, name] = table.path.as_slice() {
            databases
                .entry((&table.source, &database.0))
                .or_default()
                .insert((&schema.0, &name.0));
        }
    }

    let mut listed = BTreeMap::new();
    let mut unread = BTreeSet::new();
    for ((source, database), wanted) in databases {
        let rows = match show_tables(client, database, SHOW_PAGE).await {
            Ok(rows) => rows,
            Err(Error::Statement { code, .. }) if code == DOES_NOT_EXIST => continue,
            Err(Error::Statement { .. }) => {
                unread.extend(wanted.iter().map(|(schema, name)| {
                    TableRef {
                        source: source.clone(),
                        path: [database, schema, name]
                            .map(|part| Ident(part.to_string()))
                            .to_vec(),
                    }
                }));
                continue;
            }
            Err(e) => return Err(e),
        };
        let mut in_place = None;
        for row in rows {
            let [
                schema,
                name,
                created_on,
                kind,
                rows,
                bytes,
                retention,
                hybrid,
                iceberg,
                dynamic,
                external,
                event,
            ] = fixed::<12>(&row, "tables")?;
            let schema = text(schema, "schema_name")?;
            let name = text(name, "name")?;
            if !wanted.contains(&(schema.as_str(), name.as_str())) {
                continue;
            }
            let flag = |value: &Option<String>| value.as_deref() == Some("Y");
            let mut kinds = Vec::new();
            if flag(iceberg) {
                if in_place.is_none() {
                    in_place = Some(iceberg_in_place(client, database).await?);
                }
                if let Err(reason) = in_place
                    .as_ref()
                    .and_then(|listed| listed.get(&(schema.clone(), name.clone())))
                    .cloned()
                    .unwrap_or_else(|| {
                        Err("SHOW ICEBERG TABLES does not list it exactly once".into())
                    })
                {
                    kinds.push(format!(
                        "Iceberg table that is not served in place: {reason}"
                    ));
                }
            }
            for (set, what) in [
                (flag(hybrid), "hybrid table"),
                (flag(dynamic), "dynamic table"),
                (flag(external), "external table"),
                (flag(event), "event table"),
                (kind.as_deref() == Some("TEMPORARY"), "temporary table"),
            ] {
                if set {
                    kinds.push(what.to_string());
                }
            }
            match database_kinds.get(database).map(String::as_str) {
                Some("STANDARD") => {}
                Some(other) => kinds.push(format!("table in a database of kind {other}")),
                None => kinds.push("table in a database SHOW DATABASES does not list".into()),
            }
            let table = TableRef {
                source: source.clone(),
                path: vec![Ident(database.to_string()), Ident(schema), Ident(name)],
            };
            listed.insert(
                table.clone(),
                ListedTable {
                    table,
                    created_on: text(created_on, "created_on")?,
                    rows: number(rows, "rows")?,
                    bytes: number(bytes, "bytes")?,
                    retention_days: number(retention, "retention_time")?,
                    ineligible: kinds
                        .into_iter()
                        .map(|kind| Ineligible::UnsupportedObject { kind })
                        .collect(),
                },
            );
        }
    }
    Ok(Listing {
        tables: listed,
        unread,
    })
}

type Rows = Vec<Vec<Option<String>>>;

async fn iceberg_in_place(
    client: &Client,
    database: &str,
) -> Result<BTreeMap<(String, String), Result<(), String>>, Error> {
    let sql = format!(
        r#"show iceberg tables in database {} limit {SHOW_PAGE} ->> select "schema_name", "name", "catalog_name", "iceberg_table_type", "name_mapping" from $1"#,
        quote(database)
    );
    let rows = match client.query(&sql, &[]).await {
        Ok(rows) if rows.len() < SHOW_PAGE => rows,
        Ok(_) | Err(Error::Statement { .. }) => return Ok(BTreeMap::new()),
        Err(e) => return Err(e),
    };
    let mut listed: BTreeMap<(String, String), Result<(), String>> = BTreeMap::new();
    let mut repeated = BTreeSet::new();
    for row in &rows {
        let [schema, name, catalog, table_type, mapping] = fixed::<5>(row, "Iceberg tables")?;
        let key = (text(schema, "schema_name")?, text(name, "name")?);
        let judged = crate::iceberg::managed_in_place(
            catalog.as_deref(),
            table_type.as_deref(),
            mapping.as_deref(),
        );
        if listed.insert(key.clone(), judged).is_some() {
            repeated.insert(key);
        }
    }
    for key in repeated {
        listed.remove(&key);
    }
    Ok(listed)
}

trait Show {
    async fn tables(
        &self,
        database: &str,
        schema: Option<&str>,
        from: Option<&str>,
        limit: usize,
    ) -> Result<Rows, Error>;

    async fn schemas(
        &self,
        database: &str,
        from: Option<&str>,
        limit: usize,
    ) -> Result<Rows, Error>;
}

impl Show for Client {
    async fn tables(
        &self,
        database: &str,
        schema: Option<&str>,
        from: Option<&str>,
        limit: usize,
    ) -> Result<Rows, Error> {
        let scope = match schema {
            Some(schema) => format!("schema {}.{}", quote(database), quote(schema)),
            None => format!("database {}", quote(database)),
        };
        let from = from
            .map(|f| format!(" from {}", string_literal(f)))
            .unwrap_or_default();
        let sql = format!(
            r#"show tables in {scope} limit {limit}{from} ->> select "schema_name", "name", to_varchar(convert_timezone('UTC', "created_on"), 'YYYY-MM-DD"T"HH24:MI:SS.FF9TZH:TZM'), "kind", "rows", "bytes", "retention_time", "is_hybrid", "is_iceberg", "is_dynamic", "is_external", "is_event" from $1"#
        );
        self.query(&sql, &[]).await
    }

    async fn schemas(
        &self,
        database: &str,
        from: Option<&str>,
        limit: usize,
    ) -> Result<Rows, Error> {
        let from = from
            .map(|f| format!(" from {}", string_literal(f)))
            .unwrap_or_default();
        let sql = format!(
            r#"show schemas in database {} limit {limit}{from} ->> select "name" from $1"#,
            quote(database)
        );
        self.query(&sql, &[]).await
    }
}

async fn show_tables(show: &impl Show, database: &str, limit: usize) -> Result<Rows, Error> {
    let all = show.tables(database, None, None, limit).await?;
    if all.len() < limit {
        return Ok(all);
    }
    let mut all = Vec::new();
    for schema in pages(
        async |from| show.schemas(database, from, limit).await,
        0,
        limit,
    )
    .await?
    {
        let schema = text(&schema.into_iter().next().flatten(), "schema name")?;
        all.extend(
            pages(
                async |from| match show.tables(database, Some(&schema), from, limit).await {
                    Err(Error::Statement { code, .. }) if code == SCHEMA_DROPPED => Ok(Vec::new()),
                    listed => listed,
                },
                1,
                limit,
            )
            .await?,
        );
    }
    Ok(all)
}

async fn pages(
    mut list: impl AsyncFnMut(Option<&str>) -> Result<Rows, Error>,
    name: usize,
    limit: usize,
) -> Result<Rows, Error> {
    let mut all = Vec::new();
    let mut from: Option<String> = None;
    loop {
        let page = list(from.as_deref()).await?;
        let full = page.len() == limit;
        let last = page
            .last()
            .map(|row| text(&row.get(name).cloned().flatten(), "name"));
        all.extend(page);
        match last {
            Some(last) if full => from = Some(last?),
            _ => return Ok(all),
        }
    }
}

pub async fn read_policies(client: &Client) -> Result<Policies, Error> {
    let policy_rows = client.query(POLICY_REFERENCES, &[]).await?;
    let tag_rows = if policy_rows
        .iter()
        .any(|row| row.get(3).is_some_and(|d| d.as_deref() == Some("TAG")))
    {
        client.query(TAG_REFERENCES, &[]).await?
    } else {
        Vec::new()
    };
    policies(&policy_rows, &tag_rows)
}

/// The row and column policies on TABLE now, read from the information schema of its
/// database, which unlike the account usage views does not lag: policies set on the table or
/// its columns, and policies on the tags the table, its columns, its schema or its database
/// carry.
pub async fn live_policies(
    client: &Client,
    account: &SourceId,
    table: &TableRef,
) -> Result<Vec<String>, Error> {
    if table.source != *account {
        return Err(malformed(
            &format!("table of another account than {}", account.0),
            &format!("{} in {}", table_name(table), table.source.0),
        ));
    }
    let [database, _, _] = table.path.as_slice() else {
        return Err(malformed("table name", &table_name(table)));
    };
    let name = table_name(table);
    let mut found = BTreeSet::new();
    let on_table = format!(
        "select policy_kind, policy_db || '.' || policy_schema || '.' || policy_name \
         from table({}.information_schema.policy_references(ref_entity_name => ?, ref_entity_domain => 'table'))",
        quote(&database.0)
    );
    for row in &client.query(&on_table, &[&name]).await? {
        let [kind, policy] = fixed::<2>(row, "policies")?;
        found.insert(policy_label(kind, policy)?);
    }
    let tags = format!(
        "select tag_database, tag_schema, tag_name from table({db}.information_schema.tag_references(?, 'table')) \
         union select tag_database, tag_schema, tag_name from table({db}.information_schema.tag_references_all_columns(?, 'table'))",
        db = quote(&database.0)
    );
    for row in &client.query(&tags, &[&name, &name]).await? {
        let [tag_database, tag_schema, tag_name] = fixed::<3>(row, "tags")?;
        let tag_database = text(tag_database, "tag_database")?;
        let tag = [
            tag_database.clone(),
            text(tag_schema, "tag_schema")?,
            text(tag_name, "tag_name")?,
        ]
        .map(|part| quote(&part))
        .join(".");
        let on_tag = format!(
            "select policy_kind, policy_db || '.' || policy_schema || '.' || policy_name \
             from table({}.information_schema.policy_references(ref_entity_name => ?, ref_entity_domain => 'tag'))",
            quote(&tag_database)
        );
        for row in &client.query(&on_tag, &[&tag]).await? {
            let [kind, policy] = fixed::<2>(row, "tag policies")?;
            found.insert(policy_label(kind, policy)?);
        }
    }
    Ok(found.into_iter().collect())
}

/// The account the session is connected to, as its upper-case organization-account
/// identifier.
pub async fn connected_account(client: &Client) -> Result<SourceId, Error> {
    let rows = client
        .query(
            "select current_organization_name() || '-' || current_account_name()",
            &[],
        )
        .await?;
    let account = rows
        .into_iter()
        .next()
        .and_then(|row| row.into_iter().next());
    Ok(SourceId(
        text(&account.flatten(), "account")?.to_uppercase(),
    ))
}

pub const POLICY_PRIVILEGES: [&str; 6] = [
    "APPLY MASKING POLICY",
    "APPLY ROW ACCESS POLICY",
    "APPLY AGGREGATION POLICY",
    "APPLY PROJECTION POLICY",
    "APPLY JOIN POLICY",
    "APPLY PRIVACY POLICY",
];

/// The privileges of POLICY_PRIVILEGES that the session's role does not hold on the account,
/// directly or through the roles granted to it.
pub async fn missing_policy_privileges(client: &Client) -> Result<Vec<String>, Error> {
    Ok(missing(
        &account_privileges(client, |held| missing(held).is_empty()).await?,
    ))
}

pub(crate) async fn account_privileges(
    client: &Client,
    enough: impl Fn(&BTreeSet<String>) -> bool,
) -> Result<BTreeSet<String>, Error> {
    let role = client.query("select current_role()", &[]).await?;
    let role = text(
        &role
            .into_iter()
            .next()
            .and_then(|row| row.into_iter().next())
            .flatten(),
        "current_role",
    )?;
    if let Ok(on_account) = client.query_rows("show grants on account", &[]).await
        && let Ok(direct) = granted_directly(&on_account, &role)
        && enough(&direct)
    {
        return Ok(direct);
    }
    held_privileges(&role, async |role| {
        client
            .query_rows(&format!("show grants to role {}", quote(role)), &[])
            .await
    })
    .await
}

pub(crate) fn missing(held: &BTreeSet<String>) -> Vec<String> {
    POLICY_PRIVILEGES
        .iter()
        .filter(|privilege| !held.contains(**privilege))
        .map(|privilege| privilege.to_string())
        .collect()
}

fn granted_directly(on_account: &crate::Rows, role: &str) -> Result<BTreeSet<String>, Error> {
    let unexpected = || {
        malformed(
            "SHOW GRANTS ON ACCOUNT columns",
            &on_account.columns.join(", "),
        )
    };
    let column = |name: &str| {
        let mut named = on_account
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| c.eq_ignore_ascii_case(name));
        match (named.next(), named.next()) {
            (Some((at, _)), None) => Ok(at),
            _ => Err(unexpected()),
        }
    };
    let (privilege, granted_to, grantee) = (
        column("privilege")?,
        column("granted_to")?,
        column("grantee_name")?,
    );
    let mut held = BTreeSet::new();
    for row in &on_account.rows {
        if row.len() != on_account.columns.len() {
            return Err(malformed(
                "SHOW GRANTS ON ACCOUNT row",
                &format!("{} of {} columns", row.len(), on_account.columns.len()),
            ));
        }
        if row[granted_to].as_deref() == Some("ROLE")
            && row[grantee].as_deref() == Some(role)
            && let Some(privilege) = &row[privilege]
        {
            held.insert(privilege.clone());
        }
    }
    Ok(held)
}

async fn held_privileges(
    role: &str,
    mut grants: impl AsyncFnMut(&str) -> Result<crate::Rows, Error>,
) -> Result<BTreeSet<String>, Error> {
    let mut held = BTreeSet::new();
    let mut seen = BTreeSet::from([role.to_string()]);
    let mut pending = vec![role.to_string()];
    while let Some(role) = pending.pop() {
        let listed = grants(&role).await?;
        let column = |name: &str| {
            let mut named = listed
                .columns
                .iter()
                .enumerate()
                .filter(|(_, c)| c.eq_ignore_ascii_case(name));
            match (named.next(), named.next()) {
                (Some((at, _)), None) => Ok(at),
                _ => Err(malformed("SHOW GRANTS columns", &listed.columns.join(", "))),
            }
        };
        let (privilege, granted_on, name) =
            (column("privilege")?, column("granted_on")?, column("name")?);
        for row in &listed.rows {
            let cell = |at: usize| {
                row.get(at)
                    .ok_or_else(|| malformed("grants", &format!("{} columns", row.len())))
            };
            let (privilege, granted_on, name) = (cell(privilege)?, cell(granted_on)?, cell(name)?);
            match (privilege.as_deref(), granted_on.as_deref()) {
                (Some("USAGE"), Some("ROLE")) => {
                    let name = text(name, "name")?;
                    if seen.insert(name.clone()) {
                        pending.push(name);
                    }
                }
                (Some(privilege), Some("ACCOUNT")) => {
                    held.insert(privilege.to_string());
                }
                _ => {}
            }
        }
    }
    Ok(held)
}

fn policy_label(kind: &Option<String>, name: &Option<String>) -> Result<String, Error> {
    Ok(format!(
        "{} {}",
        text(kind, "policy_kind")?.to_lowercase().replace('_', " "),
        text(name, "policy_name")?
    ))
}

fn policies(
    policy_rows: &[Vec<Option<String>>],
    tag_rows: &[Vec<Option<String>>],
) -> Result<Policies, Error> {
    let mut policies = Policies::default();
    let mut by_tag: BTreeMap<Vec<String>, BTreeSet<String>> = BTreeMap::new();
    for row in policy_rows {
        let [database, schema, entity, domain, kind, name] = fixed::<6>(row, "policies")?;
        let domain = text(domain, "ref_entity_domain")?;
        if !(domain == "TAG"
            || domain == "COLUMN"
            || domain.ends_with("TABLE")
            || domain.ends_with("VIEW"))
        {
            continue;
        }
        let path = vec![
            text(database, "ref_database_name")?,
            text(schema, "ref_schema_name")?,
            text(entity, "ref_entity_name")?,
        ];
        let label = policy_label(kind, name)?;
        let target = if domain == "TAG" {
            &mut by_tag
        } else {
            &mut policies.by_prefix
        };
        target.entry(path).or_default().insert(label);
    }
    for row in tag_rows {
        let [
            tag_database,
            tag_schema,
            tag_name,
            domain,
            database,
            schema,
            name,
        ] = fixed::<7>(row, "tags")?;
        let tag = vec![
            text(tag_database, "tag_database")?,
            text(tag_schema, "tag_schema")?,
            text(tag_name, "tag_name")?,
        ];
        let Some(labels) = by_tag.get(&tag) else {
            continue;
        };
        let prefix = match domain.as_deref() {
            Some("DATABASE") => vec![text(name, "object_name")?],
            Some("SCHEMA") => vec![
                text(database, "object_database")?,
                text(name, "object_name")?,
            ],
            Some("TABLE" | "COLUMN") => vec![
                text(database, "object_database")?,
                text(schema, "object_schema")?,
                text(name, "object_name")?,
            ],
            _ => continue,
        };
        policies
            .by_prefix
            .entry(prefix)
            .or_default()
            .extend(labels.iter().cloned());
    }
    Ok(policies)
}

/// Credits per hour of the warehouse named WAREHOUSE, from its size.
pub async fn warehouse_credits_per_hour(client: &Client, warehouse: &str) -> Result<f64, Error> {
    let sql = format!(
        r#"show warehouses like {} ->> select "size" from $1"#,
        string_literal(warehouse)
    );
    let rows = client.query(&sql, &[]).await?;
    let [size] = first_row(&rows, &sql)?;
    let size = text(size, "size")?;
    credits_per_hour(&size).ok_or_else(|| malformed("warehouse size", &size))
}

pub(crate) fn credits_per_hour(size: &str) -> Option<f64> {
    const SIZES: [&str; 10] = [
        "X-Small", "Small", "Medium", "Large", "X-Large", "2X-Large", "3X-Large", "4X-Large",
        "5X-Large", "6X-Large",
    ];
    SIZES
        .iter()
        .position(|s| s.eq_ignore_ascii_case(size))
        .map(|steps| f64::from(1u32 << steps))
}

fn unique_ids(mut families: Vec<Family>) -> Vec<Family> {
    families.sort_by(|a, b| a.id.cmp(&b.id).then(a.tables.cmp(&b.tables)));
    let mut seen: BTreeMap<String, usize> = BTreeMap::new();
    for family in &mut families {
        let count = seen.entry(family.id.clone()).or_default();
        *count += 1;
        if *count > 1 {
            family.id = format!("{}-{count}", family.id);
        }
    }
    families
}

/// Splits a qualified name, such as `DB."My Schema".T`, into identifiers the way Snowflake
/// resolves it: unquoted identifiers are upper-cased and quoted ones are kept exactly. Names
/// Snowflake prints quote every identifier that is not upper case, so they parse unchanged.
pub fn parse_table_name(source: &SourceId, name: &str) -> Result<TableRef, Error> {
    let mut path = Vec::new();
    let mut chars = name.chars().peekable();
    loop {
        let mut part = String::new();
        if chars.peek() == Some(&'"') {
            chars.next();
            loop {
                match chars.next() {
                    Some('"') if chars.peek() == Some(&'"') => {
                        chars.next();
                        part.push('"');
                    }
                    Some('"') => break,
                    Some(c) => part.push(c),
                    None => return Err(malformed("object name", name)),
                }
            }
        } else {
            while let Some(&c) = chars.peek() {
                if c == '.' {
                    break;
                }
                part.push(c);
                chars.next();
            }
            part = part.to_uppercase();
        }
        if part.is_empty() {
            return Err(malformed("object name", name));
        }
        path.push(Ident(part));
        match chars.next() {
            None => break,
            Some('.') => {}
            Some(_) => return Err(malformed("object name", name)),
        }
    }
    Ok(TableRef {
        source: source.clone(),
        path,
    })
}

/// Writes TABLE's path the way Snowflake prints it, quoting only the identifiers an unquoted
/// name would not resolve to; [`parse_table_name`] reads it back.
pub fn table_name(table: &TableRef) -> String {
    table
        .path
        .iter()
        .map(|ident| {
            let mut chars = ident.0.chars();
            let plain = chars
                .next()
                .is_some_and(|c| c.is_ascii_uppercase() || c == '_')
                && chars
                    .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_' || c == '$');
            if plain {
                ident.0.clone()
            } else {
                quote(&ident.0)
            }
        })
        .collect::<Vec<_>>()
        .join(".")
}

pub(crate) fn quote(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

pub(crate) fn string_literal(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "''"))
}

pub(crate) fn malformed(what: &str, value: &str) -> Error {
    Error::Response {
        status: 200,
        body: format!("unexpected {what}: {value:?}"),
    }
}

pub(crate) fn first_row<'a, const N: usize>(
    rows: &'a [Vec<Option<String>>],
    sql: &str,
) -> Result<&'a [Option<String>; N], Error> {
    match rows {
        [row] => fixed::<N>(row, sql),
        _ => Err(malformed(
            "row count",
            &format!("{} rows for {sql}", rows.len()),
        )),
    }
}

pub(crate) fn fixed<'a, const N: usize>(
    row: &'a [Option<String>],
    what: &str,
) -> Result<&'a [Option<String>; N], Error> {
    row.try_into()
        .map_err(|_| malformed(what, &format!("{} columns", row.len())))
}

pub(crate) fn text(value: &Option<String>, what: &str) -> Result<String, Error> {
    value.clone().ok_or_else(|| malformed(what, "NULL"))
}

pub(crate) fn number<T: std::str::FromStr>(value: &Option<String>, what: &str) -> Result<T, Error> {
    let value = text(value, what)?;
    value.parse().map_err(|_| malformed(what, &value))
}

pub(crate) fn optional_json<T: serde::de::DeserializeOwned + Default>(
    value: &Option<String>,
    what: &str,
) -> Result<T, Error> {
    match value {
        None => Ok(T::default()),
        Some(value) => serde_json::from_str(value).map_err(|_| malformed(what, value)),
    }
}

const FAMILIES: &str = r#"
with ah as (
    select ah.query_id,
           array_sort(array_agg(distinct obj.value:"objectDomain"::string || '|' || obj.value:"objectName"::string)) as objects,
           array_agg(distinct iff(col.value:"columnName" is null, null,
               array_construct(obj.value:"objectName"::string, col.value:"columnName"::string))) as columns
    from snowflake.account_usage.access_history ah,
         lateral flatten(ah.base_objects_accessed) obj,
         lateral flatten(obj.value:"columns", outer => true) col
    where ah.query_start_time >= ?::timestamp_tz and ah.query_start_time < ?::timestamp_tz
      and array_size(ah.objects_modified) = 0
    group by ah.query_id
), da as (
    select ah.query_id,
           array_agg(distinct iff(lower(d.value:"objectDomain"::string) = 'table', null,
               coalesce(d.value:"objectDomain"::string, 'object of unknown kind') || ' '
               || coalesce(d.value:"objectName"::string, 'without a name'))) as indirect,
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
      and execution_status = 'SUCCESS' and query_type = 'SELECT'
), qa as (
    select query_id, sum(credits_attributed_compute) as credits
    from snowflake.account_usage.query_attribution_history
    where start_time >= ?::timestamp_tz and start_time < ?::timestamp_tz
    group by query_id
)
select qh.query_parameterized_hash, to_json(ah.objects), to_json(array_union_agg(ah.columns)),
       count(*), count_if(qa.query_id is null), sum(coalesce(qa.credits, 0)),
       sum(qh.credits_used_cloud_services), any_value(qh.query_text),
       to_json(array_union_agg(da.indirect)), max(coalesce(da.policies, 0)),
       count_if(ah.query_id is null)
from qh
left join ah on ah.query_id = qh.query_id
left join da on da.query_id = qh.query_id
left join qa on qa.query_id = qh.query_id
group by 1, 2
"#;

pub(crate) const WRITES: &str = r#"
select obj.value:"objectName"::string, count(distinct ah.query_id)
from snowflake.account_usage.access_history ah, lateral flatten(ah.objects_modified) obj
where ah.query_start_time >= ?::timestamp_tz and ah.query_start_time < ?::timestamp_tz
  and obj.value:"objectDomain"::string = 'Table'
group by 1
"#;

pub(crate) const POLICY_REFERENCES: &str = r#"
select ref_database_name, ref_schema_name, ref_entity_name, ref_entity_domain, policy_kind,
       policy_db || '.' || policy_schema || '.' || policy_name
from snowflake.account_usage.policy_references
"#;

pub(crate) const TAG_REFERENCES: &str = r#"
select tag_database, tag_schema, tag_name, domain, object_database, object_schema, object_name
from snowflake.account_usage.tag_references
where object_deleted is null
"#;

#[cfg(test)]
mod tests {
    use super::*;

    fn source() -> SourceId {
        SourceId("acct".into())
    }

    fn path(table: &TableRef) -> Vec<&str> {
        table.path.iter().map(|i| i.0.as_str()).collect()
    }

    #[test]
    fn object_names_split_on_dots_outside_quotes() {
        let t = parse_table_name(
            &source(),
            r#"SUPERHEAVY_TEST."My Schema.1 ""x""".TYPE_MATRIX"#,
        )
        .unwrap();
        assert_eq!(
            path(&t),
            ["SUPERHEAVY_TEST", r#"My Schema.1 "x""#, "TYPE_MATRIX"]
        );
        assert_eq!(
            path(&parse_table_name(&source(), "GENERATOR").unwrap()),
            ["GENERATOR"]
        );
        assert_eq!(
            path(&parse_table_name(&source(), r#"db."Mixed".t_1"#).unwrap()),
            ["DB", "Mixed", "T_1"]
        );
        for name in [
            "DB.S.T_1$",
            r#"DB."Mixed Case"."a""b""#,
            r#""1ST".S."lower""#,
        ] {
            assert_eq!(
                table_name(&parse_table_name(&source(), name).unwrap()),
                name
            );
        }
        for bad in ["", "A..B", "A.", r#"A."B"#, r#"A."B"C"#] {
            assert!(parse_table_name(&source(), bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn standard_warehouse_sizes_double_from_one_credit() {
        assert_eq!(credits_per_hour("X-Small"), Some(1.0));
        assert_eq!(credits_per_hour("Medium"), Some(4.0));
        assert_eq!(credits_per_hour("6X-Large"), Some(512.0));
        assert_eq!(credits_per_hour("Huge"), None);
    }

    struct Recorded(Vec<(String, String)>, Vec<String>);

    impl Show for Recorded {
        async fn tables(
            &self,
            _: &str,
            schema: Option<&str>,
            from: Option<&str>,
            limit: usize,
        ) -> Result<Rows, Error> {
            if schema.is_some_and(|schema| self.1.iter().any(|dropped| dropped == schema)) {
                return Err(Error::Statement {
                    code: "002043".into(),
                    sql_state: "02000".into(),
                    message: "Object does not exist, or operation cannot be performed.".into(),
                });
            }
            let mut rows: Vec<&(String, String)> = self
                .0
                .iter()
                .filter(|(s, n)| {
                    schema.is_none_or(|schema| s == schema)
                        && from.is_none_or(|from| n.as_str() > from)
                })
                .collect();
            rows.sort();
            Ok(rows
                .into_iter()
                .take(limit)
                .map(|(s, n)| vec![Some(s.clone()), Some(n.clone())])
                .collect())
        }

        async fn schemas(&self, _: &str, from: Option<&str>, limit: usize) -> Result<Rows, Error> {
            let schemas: BTreeSet<&String> = self
                .0
                .iter()
                .map(|(s, _)| s)
                .chain(&self.1)
                .filter(|s| from.is_none_or(|from| s.as_str() > from))
                .collect();
            Ok(schemas
                .into_iter()
                .take(limit)
                .map(|s| vec![Some(s.clone())])
                .collect())
        }
    }

    #[test]
    fn every_recorded_table_is_listed_at_any_page_size_even_when_a_schema_is_dropped_meanwhile() {
        let recorded: Vec<(String, String)> = include_str!("testdata/show_tables.tsv")
            .lines()
            .map(|line| {
                let (schema, name) = line.split_once('\t').unwrap();
                (schema.to_string(), name.to_string())
            })
            .collect();
        assert_eq!(recorded.len(), 148);
        let show = Recorded(
            recorded.clone(),
            vec!["AAA_DROPPED".into(), "ZZZ_DROPPED".into()],
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        for limit in [1, 2, 6, 50, 100, 147, 148, 149, 10_000] {
            let mut listed: Vec<(String, String)> = runtime
                .block_on(show_tables(&show, "DB", limit))
                .unwrap()
                .into_iter()
                .map(|row| (row[0].clone().unwrap(), row[1].clone().unwrap()))
                .collect();
            listed.sort();
            let mut expected = recorded.clone();
            expected.sort();
            assert_eq!(listed, expected, "page size {limit}");
        }
    }

    #[test]
    fn policy_privileges_count_only_on_the_account_through_any_granted_role() {
        let grant = |privilege: &str, on: &str, name: &str| {
            [
                "2026-12-01 09:00:00.000 -0800",
                privilege,
                on,
                name,
                "ROLE",
                "GRANTEE",
                "false",
                "ACCOUNTADMIN",
            ]
            .map(|cell| Some(cell.to_string()))
            .to_vec()
        };
        let grants = BTreeMap::from([
            (
                "SYNC",
                vec![
                    grant("USAGE", "ROLE", "POLICY_READER"),
                    grant("APPLY MASKING POLICY", "ACCOUNT", "ACCT"),
                    grant("APPLY", "ROW_ACCESS_POLICY", "DB.S.RAP"),
                    grant("USAGE", "DATABASE_ROLE", "SNOWFLAKE.GOVERNANCE_VIEWER"),
                ],
            ),
            (
                "POLICY_READER",
                vec![
                    grant("USAGE", "ROLE", "SYNC"),
                    grant("APPLY AGGREGATION POLICY", "ACCOUNT", "ACCT"),
                    grant("APPLY JOIN POLICY", "ACCOUNT", "ACCT"),
                ],
            ),
            (
                "FULL",
                vec![
                    grant("APPLY MASKING POLICY", "ACCOUNT", "ACCT"),
                    grant("APPLY ROW ACCESS POLICY", "ACCOUNT", "ACCT"),
                    grant("APPLY AGGREGATION POLICY", "ACCOUNT", "ACCT"),
                    grant("APPLY PROJECTION POLICY", "ACCOUNT", "ACCT"),
                    grant("APPLY JOIN POLICY", "ACCOUNT", "ACCT"),
                    grant("APPLY PRIVACY POLICY", "ACCOUNT", "ACCT"),
                ],
            ),
        ]);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let missing = |role: &str| {
            runtime
                .block_on(held_privileges(role, async |role| {
                    Ok(crate::Rows {
                        columns: SHOW_GRANTS_COLUMNS.map(String::from).to_vec(),
                        rows: grants.get(role).cloned().unwrap_or_default(),
                    })
                }))
                .map(|held| super::missing(&held))
                .unwrap()
        };
        assert_eq!(
            missing("SYNC"),
            [
                "APPLY ROW ACCESS POLICY",
                "APPLY PROJECTION POLICY",
                "APPLY PRIVACY POLICY"
            ]
        );
        assert_eq!(missing("FULL"), Vec::<String>::new());
        assert_eq!(missing("SELECT_ONLY"), POLICY_PRIVILEGES);
    }

    #[tokio::test]
    async fn policy_privileges_ignore_column_case_and_find_each_missing_grant() {
        let mut outcomes = Vec::new();
        for columns in [
            ["extra", "name", "granted_on", "privilege"],
            ["extra", "NAME", "GRANTED_on", "Privilege"],
        ] {
            for omitted in POLICY_PRIVILEGES {
                let (client, _) = crate::fake::fake_account(move |statement| {
                    let outcome = match statement {
                        "select current_role()" => crate::Rows {
                            columns: vec!["CURRENT_ROLE()".into()],
                            rows: vec![vec![Some("POLL_ROLE".into())]],
                        },
                        r#"show grants to role "POLL_ROLE""# => crate::Rows {
                            columns: columns.map(String::from).to_vec(),
                            rows: vec![
                                ["noise", "APPLIER", "ROLE", "USAGE"]
                                    .map(|cell| Some(cell.to_string()))
                                    .to_vec(),
                            ],
                        },
                        r#"show grants to role "APPLIER""# => crate::Rows {
                            columns: columns.map(String::from).to_vec(),
                            rows: POLICY_PRIVILEGES
                                .into_iter()
                                .filter(|privilege| *privilege != omitted)
                                .map(|privilege| {
                                    ["noise", "ACCT", "ACCOUNT", privilege]
                                        .map(|cell| Some(cell.to_string()))
                                        .to_vec()
                                })
                                .collect(),
                        },
                        other => return Err(format!("002003 unexpected statement {other}")),
                    };
                    Ok(outcome)
                })
                .await;
                outcomes.push((columns, omitted, missing_policy_privileges(&client).await));
            }
        }
        for (columns, omitted, actual) in outcomes {
            assert!(
                matches!(&actual, Ok(missing) if missing.len() == 1 && missing[0] == omitted),
                "metadata={columns:?}, expected only {omitted:?}, got {actual:?}"
            );
        }
    }

    const SHOW_GRANTS_COLUMNS: [&str; 8] = [
        "created_on",
        "privilege",
        "granted_on",
        "name",
        "granted_to",
        "grantee_name",
        "grant_option",
        "granted_by",
    ];

    #[tokio::test]
    async fn policy_privileges_are_read_from_plain_show_grants_by_column_name() {
        let (client, requests) = crate::fake::fake_account(|statement| {
            if statement == "select current_role()" {
                return Ok(crate::Rows {
                    columns: vec!["CURRENT_ROLE()".into()],
                    rows: vec![vec![Some("POLICY_READER".into())]],
                });
            }
            let columns = [
                "granted_by",
                "name",
                "granted_on",
                "privilege",
                "created_on",
            ];
            let row = |privilege: &str, on: &str, name: &str| {
                [
                    "ACCOUNTADMIN",
                    name,
                    on,
                    privilege,
                    "2026-12-01 09:00:00.000 -0800",
                ]
                .map(|cell| Some(cell.to_string()))
                .to_vec()
            };
            let rows = match statement {
                r#"show grants to role "POLICY_READER""# => vec![
                    row("USAGE", "ROLE", "APPLIER"),
                    row("APPLY MASKING POLICY", "ACCOUNT", "ACCT"),
                    row("APPLY ROW ACCESS POLICY", "ACCOUNT", "ACCT"),
                ],
                r#"show grants to role "APPLIER""# => vec![
                    row("APPLY AGGREGATION POLICY", "ACCOUNT", "ACCT"),
                    row("APPLY PROJECTION POLICY", "ACCOUNT", "ACCT"),
                    row("APPLY PRIVACY POLICY", "ACCOUNT", "ACCT"),
                ],
                other => return Err(format!("002003 unexpected statement {other}")),
            };
            Ok(crate::Rows {
                columns: columns.map(String::from).to_vec(),
                rows,
            })
        })
        .await;
        assert_eq!(
            missing_policy_privileges(&client).await.unwrap(),
            ["APPLY JOIN POLICY"]
        );
        assert_eq!(
            *requests.lock().unwrap(),
            [
                "select current_role()",
                "show grants on account",
                r#"show grants to role "POLICY_READER""#,
                r#"show grants to role "APPLIER""#,
            ]
        );
    }

    fn on_account(rows: &[(&str, &str, &str)]) -> crate::Rows {
        crate::Rows {
            columns: SHOW_GRANTS_COLUMNS.map(String::from).to_vec(),
            rows: rows
                .iter()
                .map(|(privilege, granted_to, grantee)| {
                    [
                        "2026-12-01 09:00:00.000 -0800",
                        privilege,
                        "ACCOUNT",
                        "ACCT",
                        granted_to,
                        grantee,
                        "false",
                        "ACCOUNTADMIN",
                    ]
                    .map(|cell| Some(cell.to_string()))
                    .to_vec()
                })
                .collect(),
        }
    }

    async fn privileges_with(account: crate::Rows) -> (Result<Vec<String>, Error>, Vec<String>) {
        privileges_walking(Ok(account), "APPLY JOIN POLICY").await
    }

    async fn privileges_walking(
        account: Result<crate::Rows, String>,
        walk_lacks: &'static str,
    ) -> (Result<Vec<String>, Error>, Vec<String>) {
        let (client, requests) = crate::fake::fake_account(move |statement| match statement {
            "select current_role()" => Ok(crate::Rows {
                columns: vec!["CURRENT_ROLE()".into()],
                rows: vec![vec![Some("POLICY_READER".into())]],
            }),
            "show grants on account" => account.clone(),
            r#"show grants to role "POLICY_READER""# => Ok(crate::Rows {
                columns: vec!["privilege".into(), "granted_on".into(), "name".into()],
                rows: POLICY_PRIVILEGES
                    .iter()
                    .filter(|p| **p != walk_lacks)
                    .map(|p| {
                        vec![
                            Some(p.to_string()),
                            Some("ACCOUNT".into()),
                            Some("ACCT".into()),
                        ]
                    })
                    .collect(),
            }),
            other => Err(format!("002003 unexpected statement {other}")),
        })
        .await;
        let missing = missing_policy_privileges(&client).await;
        let sent = requests.lock().unwrap().clone();
        (missing, sent)
    }

    #[tokio::test]
    async fn duplicate_account_listing_columns_fall_back_to_the_role_walk() {
        let grants = POLICY_PRIVILEGES.map(|p| (p, "ROLE", "POLICY_READER"));
        let valid = on_account(&grants);
        let mut bypassed = Vec::new();
        for column in ["PRIVILEGE", "GRANTED_TO", "GRANTEE_NAME"] {
            let mut malformed = valid.clone();
            let at = valid
                .columns
                .iter()
                .position(|c| c.eq_ignore_ascii_case(column))
                .unwrap();
            malformed.columns.push(column.into());
            for row in &mut malformed.rows {
                row.push(row[at].clone());
            }
            let (missing, sent) = privileges_walking(Ok(malformed), "").await;
            assert!(missing.unwrap().is_empty());
            if sent.len() == 2 {
                bypassed.push(column);
            }
        }
        assert!(
            bypassed.is_empty(),
            "no fallback for duplicate columns: {bypassed:?}"
        );
    }

    #[tokio::test]
    async fn a_ragged_account_listing_falls_back_to_the_role_walk() {
        let grants = POLICY_PRIVILEGES.map(|p| (p, "ROLE", "POLICY_READER"));
        let mut malformed = on_account(&grants);
        malformed.rows.push(Vec::new());
        let (missing, sent) = privileges_walking(Ok(malformed), "").await;
        assert!(missing.unwrap().is_empty());
        assert_eq!(
            sent.last().unwrap(),
            r#"show grants to role "POLICY_READER""#
        );
    }

    #[tokio::test]
    async fn a_grant_with_grant_option_counts_as_held() {
        let grants = POLICY_PRIVILEGES.map(|p| (p, "ROLE", "POLICY_READER"));
        let mut valid = on_account(&grants);
        let at = valid
            .columns
            .iter()
            .position(|c| c == "grant_option")
            .unwrap();
        for row in &mut valid.rows {
            row[at] = Some("true".into());
        }
        let (missing, sent) = privileges_with(valid).await;
        assert!(missing.unwrap().is_empty());
        assert_eq!(sent, ["select current_role()", "show grants on account"]);
    }

    #[tokio::test]
    async fn only_grants_to_the_exact_account_role_count_as_direct() {
        for (kind, role) in [
            ("ROLE", "policy_reader"),
            ("ROLE", "\"POLICY_READER\""),
            ("DATABASE ROLE", "POLICY_READER"),
            ("DATABASE_ROLE", "POLICY_READER"),
        ] {
            let grants = POLICY_PRIVILEGES.map(|p| (p, kind, role));
            let (missing, sent) = privileges_with(on_account(&grants)).await;
            assert_eq!(missing.unwrap(), ["APPLY JOIN POLICY"], "{kind}/{role}");
            assert_eq!(
                sent.last().unwrap(),
                r#"show grants to role "POLICY_READER""#
            );
        }
    }

    #[tokio::test]
    async fn privileges_granted_directly_on_the_account_skip_the_role_walk() {
        let mut rows: Vec<(&str, &str, &str)> = POLICY_PRIVILEGES
            .iter()
            .map(|p| (*p, "ROLE", "POLICY_READER"))
            .collect();
        rows.push(("CREATE DATABASE", "ROLE", "SYSADMIN"));
        let (missing, sent) = privileges_with(on_account(&rows)).await;
        assert_eq!(missing.unwrap(), Vec::<String>::new());
        assert_eq!(sent, ["select current_role()", "show grants on account"]);
    }

    #[tokio::test]
    async fn privileges_not_all_granted_directly_to_the_role_are_read_by_the_walk() {
        let other_grantee: Vec<(&str, &str, &str)> = POLICY_PRIVILEGES
            .iter()
            .map(|p| (*p, "ROLE", "OTHER_ROLE"))
            .collect();
        let to_a_user: Vec<(&str, &str, &str)> = POLICY_PRIVILEGES
            .iter()
            .map(|p| (*p, "USER", "POLICY_READER"))
            .collect();
        let four: Vec<(&str, &str, &str)> = POLICY_PRIVILEGES
            .iter()
            .filter(|p| **p != "APPLY JOIN POLICY")
            .map(|p| (*p, "ROLE", "POLICY_READER"))
            .collect();
        let malformed = crate::Rows {
            columns: vec!["privilege".into()],
            rows: vec![vec![Some("APPLY MASKING POLICY".into())]],
        };
        for account in [
            on_account(&other_grantee),
            on_account(&to_a_user),
            on_account(&four),
            malformed,
        ] {
            let (missing, sent) = privileges_with(account).await;
            assert_eq!(missing.unwrap(), ["APPLY JOIN POLICY"]);
            assert_eq!(
                sent.last().unwrap(),
                r#"show grants to role "POLICY_READER""#
            );
        }
    }

    #[tokio::test]
    async fn a_refused_show_grants_on_account_falls_back_to_the_role_walk() {
        let (missing, sent) = privileges_walking(
            Err("003001 Insufficient privileges to operate on account 'ACCT'".into()),
            "APPLY PRIVACY POLICY",
        )
        .await;
        assert_eq!(missing.unwrap(), ["APPLY PRIVACY POLICY"]);
        assert_eq!(
            sent,
            [
                "select current_role()",
                "show grants on account",
                r#"show grants to role "POLICY_READER""#,
            ]
        );
    }

    #[tokio::test]
    async fn a_role_without_apply_privacy_policy_directly_or_through_its_roles_lacks_it() {
        let direct: Vec<(&str, &str, &str)> = POLICY_PRIVILEGES
            .iter()
            .filter(|p| **p != "APPLY PRIVACY POLICY")
            .map(|p| (*p, "ROLE", "POLICY_READER"))
            .collect();
        let (missing, sent) =
            privileges_walking(Ok(on_account(&direct)), "APPLY PRIVACY POLICY").await;
        assert_eq!(missing.unwrap(), ["APPLY PRIVACY POLICY"]);
        assert_eq!(
            sent.last().unwrap(),
            r#"show grants to role "POLICY_READER""#
        );
    }

    #[tokio::test]
    async fn show_grants_without_a_needed_column_fails_the_privilege_check() {
        let (client, _) = crate::fake::fake_account(|statement| {
            Ok(if statement == "select current_role()" {
                crate::Rows {
                    columns: vec!["CURRENT_ROLE()".into()],
                    rows: vec![vec![Some("POLICY_READER".into())]],
                }
            } else {
                crate::Rows {
                    columns: vec!["privilege".into(), "name".into()],
                    rows: vec![vec![
                        Some("APPLY MASKING POLICY".into()),
                        Some("ACCT".into()),
                    ]],
                }
            })
        })
        .await;
        assert!(missing_policy_privileges(&client).await.is_err());
    }

    #[test]
    fn account_and_user_policies_restrict_no_table() {
        let t = |p: &str| parse_table_name(&source(), p).unwrap();
        let row = |cells: &[Option<&str>]| cells.iter().map(|c| c.map(String::from)).collect();
        let policy_rows = vec![
            row(&[
                None,
                None,
                Some("ACCT"),
                Some("ACCOUNT"),
                Some("NETWORK_POLICY"),
                Some("NP"),
            ]),
            row(&[
                None,
                None,
                Some("SVC"),
                Some("USER"),
                Some("AUTHENTICATION_POLICY"),
                Some("AP"),
            ]),
            row(&[
                Some("DB"),
                Some("S"),
                Some("T"),
                Some("TABLE"),
                Some("MASKING_POLICY"),
                Some("DB.S.MP"),
            ]),
            row(&[
                Some("DB"),
                Some("GOV"),
                Some("PII"),
                Some("TAG"),
                Some("MASKING_POLICY"),
                Some("DB.GOV.MP_TAG"),
            ]),
        ];
        let tag_rows = vec![row(&[
            Some("DB"),
            Some("GOV"),
            Some("PII"),
            Some("SCHEMA"),
            Some("DB"),
            None,
            Some("TAGGED"),
        ])];
        let policies = policies(&policy_rows, &tag_rows).unwrap();
        assert_eq!(
            policies.of(&t("DB.S.T")),
            Policy::Protected(vec!["masking policy DB.S.MP".into()])
        );
        assert_eq!(
            policies.of(&t("DB.TAGGED.X")),
            Policy::Protected(vec!["masking policy DB.GOV.MP_TAG".into()])
        );
        assert_eq!(policies.of(&t("DB.S.OTHER")), Policy::None);
    }

    #[test]
    fn policies_reach_tables_through_their_database_schema_or_table() {
        let t = |p: &str| parse_table_name(&source(), p).unwrap();
        let mut policies = Policies::default();
        for (prefix, name) in [
            (vec!["DB", "S", "T"], "row access policy RAP"),
            (vec!["DB", "TAGGED"], "masking policy MP_TAG"),
            (vec!["DB", "S", "T"], "masking policy MP"),
        ] {
            policies
                .by_prefix
                .entry(prefix.into_iter().map(String::from).collect())
                .or_default()
                .insert(name.into());
        }
        assert_eq!(
            policies.of(&t("DB.S.T")),
            Policy::Protected(vec![
                "masking policy MP".into(),
                "row access policy RAP".into()
            ])
        );
        assert_eq!(
            policies.of(&t("DB.TAGGED.ANY")),
            Policy::Protected(vec!["masking policy MP_TAG".into()])
        );
        assert_eq!(policies.of(&t("DB.S.T2")), Policy::None);
        assert_eq!(policies.of(&t("DB.TAGGEDX.ANY")), Policy::None);
    }

    #[test]
    fn views_policies_and_missing_lineage_make_a_family_unsupported() {
        let row = |cells: [Option<&str>; 11]| cells.map(|c| c.map(String::from)).to_vec();
        let one_table = Some(r#"["Table|DB.S.T"]"#);
        let id_column = Some(r#"[["DB.S.T","ID"]]"#);
        let rows = vec![
            row([
                Some("plain"),
                one_table,
                id_column,
                Some("5"),
                Some("0"),
                Some("0.5"),
                Some("0.01"),
                Some("select id from db.s.t where id = 1"),
                Some("[]"),
                Some("0"),
                Some("0"),
            ]),
            row([
                Some("view"),
                one_table,
                id_column,
                Some("2"),
                Some("0"),
                Some("1"),
                Some("0"),
                None,
                Some(r#"["View DB.S.V"]"#),
                Some("0"),
                Some("0"),
            ]),
            row([
                Some("policy"),
                one_table,
                id_column,
                Some("1"),
                Some("1"),
                Some("0"),
                Some("0"),
                None,
                Some("[]"),
                Some("1"),
                Some("0"),
            ]),
            row([
                Some("partly"),
                one_table,
                id_column,
                Some("3"),
                Some("0"),
                Some("0"),
                Some("0"),
                None,
                Some("[]"),
                Some("0"),
                Some("0"),
            ]),
            row([
                Some("partly"),
                None,
                None,
                Some("2"),
                Some("2"),
                Some("0"),
                Some("0"),
                None,
                None,
                Some("0"),
                Some("2"),
            ]),
        ];
        let parsed = families(&rows, &source()).unwrap();
        assert_eq!(parsed.unattributed_queries, 3);
        let by_id: BTreeMap<&str, &Family> =
            parsed.families.iter().map(|f| (f.id.as_str(), f)).collect();
        assert!(by_id["plain"].unsupported.is_empty());
        assert!((by_id["plain"].credits - 0.51).abs() < 1e-12);
        assert_eq!(by_id["plain"].predicates.len(), 2);
        assert_eq!(by_id["view"].unsupported, ["reads View DB.S.V directly"]);
        assert_eq!(
            by_id["policy"].unsupported,
            ["reads data under a row or column policy"]
        );
        let lineage = ["2 reads of this shape have no access-history lineage"];
        assert_eq!(by_id["partly"].unsupported, lineage);
        assert_eq!(by_id["partly-2"].unsupported, lineage);
        assert!(by_id["partly"].tables.is_empty());
        assert_eq!(by_id["partly-2"].tables.len(), 1);
    }

    #[test]
    fn duplicate_hashes_over_different_tables_get_distinct_ids() {
        let family = |id: &str, table: &str| Family {
            id: id.into(),
            tables: [parse_table_name(&source(), table).unwrap()].into(),
            queries: 1,
            credits: 0.0,
            predicates: Vec::new(),
            unsupported: Vec::new(),
        };
        let ids: Vec<String> = unique_ids(vec![
            family("h", "DB.S.B"),
            family("g", "DB.S.A"),
            family("h", "DB.S.A"),
        ])
        .into_iter()
        .map(|f| f.id)
        .collect();
        assert_eq!(ids, ["g", "h", "h-2"]);
    }

    #[test]
    fn literals_and_identifiers_are_escaped() {
        assert_eq!(quote(r#"a"b"#), r#""a""b""#);
        assert_eq!(string_literal(r"it's\x"), r"'it''s\\x'");
    }

    fn answer(rows: &[&[Option<&str>]]) -> crate::Rows {
        crate::Rows {
            columns: vec!["c".into(); rows.first().map_or(0, |r| r.len())],
            rows: rows
                .iter()
                .map(|r| r.iter().map(|c| c.map(str::to_owned)).collect())
                .collect(),
        }
    }

    #[tokio::test]
    async fn only_iceberg_tables_snowflake_manages_without_a_name_mapping_stay_eligible() {
        let (client, requests) = crate::fake::fake_account(|sql| {
            Ok(if sql.starts_with("show databases") {
                answer(&[&[Some("SALES"), Some("STANDARD")]])
            } else if sql.starts_with("show tables in database") {
                let table = |name, iceberg| {
                    [
                        Some("PUBLIC"),
                        Some(name),
                        Some("2026-11-30T00:00:00.000000000Z"),
                        Some("TABLE"),
                        Some("10"),
                        Some("4096"),
                        Some("1"),
                        Some("N"),
                        Some(iceberg),
                        Some("N"),
                        Some("N"),
                        Some("N"),
                    ]
                };
                answer(&[
                    &table("ORDERS", "Y"),
                    &table("CUSTOMERS", "Y"),
                    &table("MAPPED", "Y"),
                    &table("UNLISTED", "Y"),
                    &table("RETURNS", "N"),
                ])
            } else if sql.starts_with(r#"show iceberg tables in database "SALES""#) {
                answer(&[
                    &[
                        Some("PUBLIC"),
                        Some("ORDERS"),
                        Some("SNOWFLAKE"),
                        Some("NOT ICEBERG"),
                        None,
                    ],
                    &[
                        Some("PUBLIC"),
                        Some("CUSTOMERS"),
                        Some("GLUE"),
                        Some("UNMANAGED"),
                        None,
                    ],
                    &[
                        Some("PUBLIC"),
                        Some("MAPPED"),
                        Some("SNOWFLAKE"),
                        Some("NOT ICEBERG"),
                        Some(r#"[{"field-id":1,"names":["id"]}]"#),
                    ],
                ])
            } else {
                return Err(format!("002003 unexpected {sql}"));
            })
        })
        .await;
        let table = |name: &str| TableRef {
            source: source(),
            path: ["SALES", "PUBLIC", name].map(|p| Ident(p.into())).to_vec(),
        };
        let wanted: BTreeSet<TableRef> = ["ORDERS", "CUSTOMERS", "MAPPED", "UNLISTED", "RETURNS"]
            .into_iter()
            .map(table)
            .collect();
        let listed = list_tables(&client, &wanted).await.unwrap().tables;
        let in_place = |name: &str| {
            listed[&table(name)].ineligible.iter().any(|reason| {
                matches!(reason, Ineligible::UnsupportedObject { kind }
                    if kind.starts_with("Iceberg table that is not served in place: "))
            })
        };
        assert!(listed[&table("ORDERS")].ineligible.is_empty());
        assert!(listed[&table("RETURNS")].ineligible.is_empty());
        for refused in ["CUSTOMERS", "MAPPED", "UNLISTED"] {
            assert!(
                in_place(refused),
                "{refused}: {:?}",
                listed[&table(refused)]
            );
        }
        let iceberg_listings = requests
            .lock()
            .unwrap()
            .iter()
            .filter(|sql| sql.starts_with("show iceberg tables"))
            .count();
        assert_eq!(iceberg_listings, 1);
    }
}

#[cfg(test)]
mod account_listing {
    use super::*;

    const GRANT_COLUMNS: [&str; 8] = [
        "created_on",
        "privilege",
        "granted_on",
        "name",
        "granted_to",
        "grantee_name",
        "grant_option",
        "granted_by",
    ];

    fn listing(columns: &[&str], rows: Vec<Vec<Option<&str>>>) -> crate::Rows {
        crate::Rows {
            columns: columns.iter().map(|c| c.to_string()).collect(),
            rows: rows
                .into_iter()
                .map(|r| r.into_iter().map(|c| c.map(String::from)).collect())
                .collect(),
        }
    }

    fn all_six(
        grant_option: &'static str,
        granted_to: &'static str,
        grantee: &'static str,
    ) -> Vec<Vec<Option<&'static str>>> {
        POLICY_PRIVILEGES
            .iter()
            .map(|p| {
                vec![
                    Some("2026-12-01 09:00:00.000 -0800"),
                    Some(*p),
                    Some("ACCOUNT"),
                    Some("ACCT"),
                    Some(granted_to),
                    Some(grantee),
                    Some(grant_option),
                    Some("ACCOUNTADMIN"),
                ]
            })
            .collect()
    }

    async fn check(
        role: &'static str,
        on_account: Result<crate::Rows, String>,
    ) -> (Vec<String>, Vec<String>) {
        let walk = format!("show grants to role {}", quote(role));
        let (client, requests) = crate::fake::fake_account(move |statement| {
            if statement == "select current_role()" {
                return Ok(crate::Rows {
                    columns: vec!["CURRENT_ROLE()".into()],
                    rows: vec![vec![Some(role.into())]],
                });
            }
            if statement == "show grants on account" {
                return on_account.clone();
            }
            if statement == walk {
                return Ok(crate::Rows {
                    columns: vec!["privilege".into(), "granted_on".into(), "name".into()],
                    rows: POLICY_PRIVILEGES
                        .iter()
                        .filter(|p| **p != "APPLY PRIVACY POLICY")
                        .map(|p| {
                            vec![
                                Some(p.to_string()),
                                Some("ACCOUNT".into()),
                                Some("ACCT".into()),
                            ]
                        })
                        .collect(),
                });
            }
            Err(format!("002003 unexpected statement {statement}"))
        })
        .await;
        let missing = missing_policy_privileges(&client).await.unwrap();
        let sent = requests.lock().unwrap().clone();
        (missing, sent)
    }

    async fn walks_and_lacks_privacy(role: &'static str, on_account: Result<crate::Rows, String>) {
        let (missing, sent) = check(role, on_account).await;
        assert_eq!(missing, ["APPLY PRIVACY POLICY"], "{sent:#?}");
        assert!(
            sent.iter().any(|s| s.starts_with("show grants to role")),
            "{sent:#?}"
        );
    }

    #[tokio::test]
    async fn grants_to_a_differently_cased_role_are_not_the_current_roles() {
        walks_and_lacks_privacy(
            "policy_reader",
            Ok(listing(
                &GRANT_COLUMNS,
                all_six("false", "ROLE", "POLICY_READER"),
            )),
        )
        .await;
        walks_and_lacks_privacy(
            "POLICY_READER",
            Ok(listing(
                &GRANT_COLUMNS,
                all_six("false", "ROLE", "policy_reader"),
            )),
        )
        .await;
        walks_and_lacks_privacy(
            "POLICY_READER",
            Ok(listing(
                &GRANT_COLUMNS,
                all_six("false", "ROLE", "POLICY_READER "),
            )),
        )
        .await;
        walks_and_lacks_privacy(
            "POLICY_READER",
            Ok(listing(
                &GRANT_COLUMNS,
                all_six("false", "ROLE", "\"POLICY_READER\""),
            )),
        )
        .await;
    }

    #[tokio::test]
    async fn grants_to_other_grantee_kinds_with_the_roles_name_walk() {
        for granted_to in [
            "DATABASE_ROLE",
            "APPLICATION_ROLE",
            "APPLICATION",
            "SHARE",
            "USER",
            "role",
            "",
            "ROLE ",
        ] {
            walks_and_lacks_privacy(
                "POLICY_READER",
                Ok(listing(
                    &GRANT_COLUMNS,
                    all_six("false", granted_to, "POLICY_READER"),
                )),
            )
            .await;
        }
        walks_and_lacks_privacy(
            "POLICY_READER",
            Ok(listing(
                &GRANT_COLUMNS,
                all_six("false", "DATABASE_ROLE", "DB.POLICY_READER"),
            )),
        )
        .await;
    }

    #[tokio::test]
    async fn grant_option_rows_count_once_either_way() {
        let mut rows = all_six("true", "ROLE", "POLICY_READER");
        rows.extend(all_six("false", "ROLE", "POLICY_READER"));
        let (missing, sent) = check("POLICY_READER", Ok(listing(&GRANT_COLUMNS, rows))).await;
        assert!(missing.is_empty());
        assert_eq!(sent, ["select current_role()", "show grants on account"]);
    }

    #[tokio::test]
    async fn lowercase_privilege_names_walk() {
        let rows = all_six("false", "ROLE", "POLICY_READER")
            .into_iter()
            .map(|mut r| {
                r[1] = r[1].map(|p| Box::leak(p.to_lowercase().into_boxed_str()) as &str);
                r
            })
            .collect();
        walks_and_lacks_privacy("POLICY_READER", Ok(listing(&GRANT_COLUMNS, rows))).await;
    }

    #[tokio::test]
    async fn null_or_short_cells_walk() {
        let nulls = all_six("false", "ROLE", "POLICY_READER")
            .into_iter()
            .map(|mut r| {
                r[5] = None;
                r
            })
            .collect();
        walks_and_lacks_privacy("POLICY_READER", Ok(listing(&GRANT_COLUMNS, nulls))).await;
        let short = all_six("false", "ROLE", "POLICY_READER")
            .into_iter()
            .map(|mut r| {
                r.truncate(5);
                r
            })
            .collect();
        walks_and_lacks_privacy("POLICY_READER", Ok(listing(&GRANT_COLUMNS, short))).await;
    }

    #[tokio::test]
    async fn listing_without_a_needed_column_walks() {
        for drop in ["privilege", "granted_to", "grantee_name"] {
            let keep: Vec<usize> = (0..8).filter(|i| GRANT_COLUMNS[*i] != drop).collect();
            let columns: Vec<&str> = keep.iter().map(|i| GRANT_COLUMNS[*i]).collect();
            let rows = all_six("false", "ROLE", "POLICY_READER")
                .into_iter()
                .map(|r| keep.iter().map(|i| r[*i]).collect())
                .collect();
            walks_and_lacks_privacy("POLICY_READER", Ok(listing(&columns, rows))).await;
        }
    }

    #[tokio::test]
    async fn refused_or_failing_listing_walks() {
        for error in [
            "003001 Insufficient privileges to operate on account 'ACCT'",
            "390114 Authentication token has expired",
            "000604 SQL execution canceled",
        ] {
            walks_and_lacks_privacy("POLICY_READER", Err(error.into())).await;
        }
        walks_and_lacks_privacy("POLICY_READER", Ok(listing(&GRANT_COLUMNS, vec![]))).await;
    }

    #[tokio::test]
    async fn duplicate_grantee_column_walks() {
        let mut columns = GRANT_COLUMNS.to_vec();
        columns.push("grantee_name");
        let rows = all_six("false", "ROLE", "POLICY_READER")
            .into_iter()
            .map(|mut r| {
                r.push(Some("OTHER_ROLE"));
                r
            })
            .collect();
        walks_and_lacks_privacy("POLICY_READER", Ok(listing(&columns, rows))).await;
    }
}
