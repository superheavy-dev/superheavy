use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use sha2::{Digest, Sha256};
use superheavy_core::policy::{
    Classification, MappingTable, PolicyState, ReadPolicies, RowAccess, TablePolicies,
};
use superheavy_core::{Ident, SourceId, TableRef};

use crate::access_log::{account_privileges, missing};
use crate::metadata;
use crate::row_access::{MappingColumn, Rejection, TableColumns, classify};
use crate::source::{SourceError, quote, read_tokens, server_now};
use crate::{Client, Rows};

const SHOW_LIMIT: usize = 10_000;
const TABLES_PER_REFERENCES_READ: usize = 50;

const REFERENCE_COLUMNS: [&str; 7] = [
    "T",
    "POLICY_DB",
    "POLICY_SCHEMA",
    "POLICY_NAME",
    "POLICY_KIND",
    "REF_COLUMN_NAME",
    "POLICY_STATUS",
];
const ACTIVE: &str = "ACTIVE";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Masking,
    RowAccess,
    Aggregation,
    Projection,
    Join,
    Privacy,
    StorageLifecycle,
    DataMovement,
}

impl Kind {
    const ALL: [Kind; 8] = [
        Kind::Masking,
        Kind::RowAccess,
        Kind::Aggregation,
        Kind::Projection,
        Kind::Join,
        Kind::Privacy,
        Kind::StorageLifecycle,
        Kind::DataMovement,
    ];

    fn name(self) -> &'static str {
        match self {
            Kind::Masking => "MASKING",
            Kind::RowAccess => "ROW ACCESS",
            Kind::Aggregation => "AGGREGATION",
            Kind::Projection => "PROJECTION",
            Kind::Join => "JOIN",
            Kind::Privacy => "PRIVACY",
            Kind::StorageLifecycle => "STORAGE LIFECYCLE",
            Kind::DataMovement => "DATA MOVEMENT",
        }
    }

    fn apply(self) -> String {
        format!("APPLY {} POLICY", self.name())
    }
}

/// The states one [`PolicyPoller::cycle`] read.
#[derive(Debug)]
pub struct PolicyCycle {
    /// The state of each table, in the order the cycle was given them.
    pub states: Vec<PolicyState>,
    /// Whether the cycle may have resumed the warehouse. A cycle that found no policy in the
    /// account read only statements that need none.
    pub used_warehouse: bool,
}

#[derive(Clone, Copy)]
enum Warehouse {
    Used,
    Unused,
}

/// Reads the policies on mirrored tables through a role that holds every APPLY privilege on
/// the account, which Snowflake requires before it shows any policy attachment. That role can
/// also change policies, so the poller only reads, and everything else reads its output.
///
/// Snowflake answers a role without those privileges with empty lists, not errors, so every
/// cycle tests the privileges and DESCRIBEs every policy it finds; a failure of either makes
/// every table's policies unknown for that cycle.
pub struct PolicyPoller {
    client: Client,
    source: SourceId,
    every: Duration,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct Policy {
    kind: String,
    path: [Ident; 3],
}

impl Policy {
    fn label(&self) -> String {
        format!(
            "{} {}",
            self.kind.to_lowercase().replace('_', " "),
            self.path
                .iter()
                .map(|p| p.0.as_str())
                .collect::<Vec<_>>()
                .join(".")
        )
    }

    fn describe_kind(&self) -> Option<&'static str> {
        match self.kind.as_str() {
            "MASKING_POLICY" => Some("MASKING POLICY"),
            "ROW_ACCESS_POLICY" => Some("ROW ACCESS POLICY"),
            "PROJECTION_POLICY" => Some("PROJECTION POLICY"),
            "AGGREGATION_POLICY" => Some("AGGREGATION POLICY"),
            "JOIN_POLICY" => Some("JOIN POLICY"),
            _ => None,
        }
    }
}

#[derive(Default)]
struct Attached {
    excluded: BTreeSet<Ident>,
    live: BTreeSet<String>,
    row_access: Option<Policy>,
    policies: Vec<Policy>,
}

struct Mappings {
    columns: BTreeMap<TableRef, TableColumns>,
    values: BTreeMap<MappingColumn, BTreeSet<String>>,
    versions: Vec<MappingTable>,
}

impl PolicyPoller {
    /// Reads the tables of `source` through `client`, whose role holds APPLY MASKING POLICY,
    /// APPLY ROW ACCESS POLICY, APPLY AGGREGATION POLICY, APPLY PROJECTION POLICY, APPLY JOIN
    /// POLICY and APPLY PRIVACY POLICY on the account, REFERENCES on each mirrored table, SELECT
    /// on each mapping table, and a warehouse: POLICY_REFERENCES and the mapping-table reads need
    /// one. A role that also holds APPLY STORAGE LIFECYCLE POLICY and APPLY DATA MOVEMENT POLICY
    /// on the account skips both while the account has no policy of any kind. A cycle starts
    /// every `every`, and each state it writes serves for [`PolicyState::max_age_for`] that
    /// interval.
    pub fn new(client: Client, source: SourceId, every: Duration) -> Self {
        Self {
            client,
            source,
            every,
        }
    }

    /// How often a cycle starts.
    pub fn every(&self) -> Duration {
        self.every
    }

    /// One cycle: the state of each of `tables`, in order. Fails only when the source clock
    /// cannot be read, so the cycle has no instants to stamp; the states written before then
    /// age out instead. Errors never carry Snowflake's message, which can name the role.
    pub async fn cycle(&self, tables: &[TableRef]) -> Result<PolicyCycle, String> {
        let clock = |e: SourceError| match e {
            SourceError::Snowflake(e) => format!("the source clock could not be read: {}", why(&e)),
            other => format!("the source clock could not be read: {other}"),
        };
        let read_from = server_now(&self.client).await.map_err(clock)?;
        let read = self.read(tables).await;
        let read_until = server_now(&self.client).await.map_err(clock)?;
        let used_warehouse = !matches!(read, Ok((_, Warehouse::Unused)));
        let states = tables
            .iter()
            .enumerate()
            .map(|(i, table)| PolicyState {
                table: table.clone(),
                read_from,
                read_until,
                max_age_seconds: PolicyState::max_age_for(self.every).as_secs(),
                policies: match &read {
                    Ok((policies, _)) => policies[i].clone(),
                    Err(reason) => TablePolicies::Unknown {
                        reason: reason.clone(),
                    },
                },
            })
            .collect();
        Ok(PolicyCycle {
            states,
            used_warehouse,
        })
    }

    async fn read(&self, tables: &[TableRef]) -> Result<(Vec<TablePolicies>, Warehouse), String> {
        let sweep = sweeps_every_kind(&self.privileges().await?);
        let read = self.read_attached(tables, sweep).await?;
        let swept = sweeps_every_kind(&self.privileges().await?);
        if matches!(read, (_, Warehouse::Unused)) && !swept {
            return Err(
                "the policy role lost an APPLY privilege while its policies were listed".into(),
            );
        }
        Ok(read)
    }

    async fn privileges(&self) -> Result<BTreeSet<String>, String> {
        let held = account_privileges(&self.client, sweeps_every_kind)
            .await
            .map_err(|e| {
                format!(
                    "the policy role's privileges could not be read: {}",
                    why(&e)
                )
            })?;
        let missing = missing(&held);
        if !missing.is_empty() {
            return Err(format!(
                "the policy role lacks {} on the account, so Snowflake hides policies from it",
                missing.join(", ")
            ));
        }
        Ok(held)
    }

    async fn read_attached(
        &self,
        tables: &[TableRef],
        sweep: bool,
    ) -> Result<(Vec<TablePolicies>, Warehouse), String> {
        let paths: Vec<Result<[Ident; 3], String>> = tables
            .iter()
            .map(|t| match t.path.as_slice() {
                [d, s, n] if t.source == self.source => Ok([d.clone(), s.clone(), n.clone()]),
                _ => Err(format!(
                    "{:?} is not a database.schema.table in this source",
                    t.path
                )),
            })
            .collect();
        let valid: Vec<&[Ident; 3]> = paths.iter().filter_map(|p| p.as_ref().ok()).collect();
        if sweep && self.account_has_no_policies().await {
            let read = self.read_listed(&paths, &valid, Warehouse::Unused).await?;
            if self.account_has_no_policies().await {
                return Ok((read, Warehouse::Unused));
            }
        }
        let read = self.read_listed(&paths, &valid, Warehouse::Used).await?;
        Ok((read, Warehouse::Used))
    }

    // Snowflake: SHOW <kind> POLICIES IN ACCOUNT needs no warehouse, unlike POLICY_REFERENCES,
    // and lists only the policies the role may see. A role holding the account-level APPLY
    // privilege of a kind sees every policy of that kind, including those in databases and
    // schemas it has no privilege on, so empty lists for every kind POLICY_REFERENCES can return
    // mean no table carries a policy, directly or through a tag.
    async fn account_has_no_policies(&self) -> bool {
        for kind in Kind::ALL {
            match self
                .client
                .query_rows(&format!("SHOW {} POLICIES IN ACCOUNT", kind.name()), &[])
                .await
            {
                Ok(rows) if rows.rows.is_empty() => {}
                _ => return false,
            }
        }
        true
    }

    async fn read_listed(
        &self,
        paths: &[Result<[Ident; 3], String>],
        valid: &[&[Ident; 3]],
        warehouse: Warehouse,
    ) -> Result<Vec<TablePolicies>, String> {
        let created = self.created(valid).await;
        let columns = self.columns(valid).await;
        let attached = match warehouse {
            Warehouse::Used => self.attachments(valid).await?,
            Warehouse::Unused => valid
                .iter()
                .map(|path| ((*path).clone(), Ok(Attached::default())))
                .collect(),
        };
        let mut described: HashMap<Policy, Vec<Option<String>>> = HashMap::new();
        for policy in attached
            .values()
            .filter_map(|a| a.as_ref().ok())
            .flat_map(|a| a.policies.iter().cloned())
        {
            if described.contains_key(&policy) {
                continue;
            }
            if let Some(row) = self.describe(&policy).await? {
                described.insert(policy, row);
            }
        }
        let mut row_access: HashMap<Policy, RowAccess> = HashMap::new();
        for (policy, row) in &described {
            if policy.kind == "ROW_ACCESS_POLICY" {
                row_access.insert(policy.clone(), self.row_access(policy, row).await?);
            }
        }
        let created_after = self.created(valid).await;
        Ok(paths
            .iter()
            .map(|path| {
                let unknown = |reason: String| TablePolicies::Unknown { reason };
                let path = match path {
                    Ok(path) => path,
                    Err(e) => return unknown(e.clone()),
                };
                let created_on = match (created.get(path), created_after.get(path)) {
                    (Some(Err(e)), _) | (_, Some(Err(e))) => return unknown(e.clone()),
                    (Some(Ok(before)), Some(Ok(after))) if before == after => *before,
                    _ => {
                        return unknown(
                            "the table was replaced while its policies were read".into(),
                        );
                    }
                };
                let columns = match columns.get(path) {
                    Some(Ok(columns)) => columns.clone(),
                    Some(Err(e)) => return unknown(e.clone()),
                    None => return unknown("SHOW COLUMNS listed no columns for the table".into()),
                };
                let attached = match &attached[path] {
                    Ok(attached) => attached,
                    Err(e) => return unknown(e.clone()),
                };
                TablePolicies::Read(Box::new(ReadPolicies {
                    created_on,
                    columns,
                    excluded: attached.excluded.clone(),
                    live: attached.live.clone(),
                    row_access: attached.row_access.as_ref().map(|p| row_access[p].clone()),
                }))
            })
            .collect())
    }

    async fn created(&self, paths: &[&[Ident; 3]]) -> HashMap<[Ident; 3], Result<i64, String>> {
        let mut schemas: BTreeMap<[&Ident; 2], BTreeSet<&Ident>> = BTreeMap::new();
        for [database, schema, name] in paths.iter().copied() {
            schemas.entry([database, schema]).or_default().insert(name);
        }
        let mut found = HashMap::new();
        for ([database, schema], names) in schemas {
            let sql = format!(
                "SHOW TABLES IN SCHEMA {}.{}",
                quote(database),
                quote(schema)
            );
            let listed = match self.client.query_rows(&sql, &[]).await {
                Ok(rows) => metadata::parse_show_tables(&rows)
                    .map_err(|e| format!("unexpected SHOW TABLES result: {e}")),
                Err(e) => Err(format!("SHOW TABLES failed: {}", why(&e))),
            };
            for name in names {
                let created_on = listed.as_ref().map_err(Clone::clone).and_then(|listed| {
                    match listed
                        .iter()
                        .filter(|t| t.name == *name)
                        .collect::<Vec<_>>()
                        .as_slice()
                    {
                        [t] => Ok(t.created_on),
                        _ => Err("SHOW TABLES did not list the table once".to_string()),
                    }
                });
                found.insert([database.clone(), schema.clone(), name.clone()], created_on);
            }
        }
        found
    }

    async fn columns(
        &self,
        paths: &[&[Ident; 3]],
    ) -> HashMap<[Ident; 3], Result<Vec<(Ident, String)>, String>> {
        let mut schemas: BTreeMap<[&Ident; 2], BTreeSet<&Ident>> = BTreeMap::new();
        for [database, schema, name] in paths.iter().copied() {
            schemas.entry([database, schema]).or_default().insert(name);
        }
        let mut found = HashMap::new();
        for ([database, schema], names) in schemas {
            let qualified = format!("{}.{}", quote(database), quote(schema));
            let in_table =
                |name: &Ident| format!("SHOW COLUMNS IN TABLE {qualified}.{}", quote(name));
            let mut listings = Vec::new();
            if names.len() > 1 {
                listings.push((
                    None,
                    self.show_columns(&format!("SHOW COLUMNS IN SCHEMA {qualified}"))
                        .await,
                ));
            }
            if names.len() == 1 || matches!(listings.first(), Some((_, Err(_)))) {
                listings.clear();
                for name in &names {
                    listings.push((Some(*name), self.show_columns(&in_table(name)).await));
                }
            }
            for (only, listing) in listings {
                match listing {
                    Ok(columns) => {
                        for column in columns {
                            if names.contains(&column.table)
                                && only.is_none_or(|n| *n == column.table)
                            {
                                let key = [database.clone(), schema.clone(), column.table.clone()];
                                let entry = found.entry(key).or_insert_with(|| Ok(Vec::new()));
                                if let Ok(list) = entry {
                                    list.push((column.name, metadata::policy_type(&column.ty)));
                                }
                            }
                        }
                    }
                    Err(e) => {
                        for name in names.iter().filter(|n| only.is_none_or(|o| o == **n)) {
                            found.insert(
                                [database.clone(), schema.clone(), (*name).clone()],
                                Err(e.clone()),
                            );
                        }
                    }
                }
            }
        }
        found
    }

    async fn show_columns(&self, sql: &str) -> Result<Vec<metadata::ShowColumn>, String> {
        let rows = self
            .client
            .query_rows(sql, &[])
            .await
            .map_err(|e| format!("SHOW COLUMNS failed: {}", why(&e)))?;
        if rows.rows.len() >= SHOW_LIMIT {
            return Err(format!(
                "SHOW COLUMNS returned {} rows, the most it returns",
                rows.rows.len()
            ));
        }
        metadata::parse_show_columns(&rows)
            .map_err(|e| format!("unexpected SHOW COLUMNS result: {e}"))
    }

    // Snowflake: POLICY_REFERENCES called by policy name lists a policy attached through a tag under the
    // tag instead of the columns it reaches.
    async fn attachments(
        &self,
        paths: &[&[Ident; 3]],
    ) -> Result<HashMap<[Ident; 3], Result<Attached, String>>, String> {
        let mut attached = HashMap::new();
        for batch in paths.chunks(TABLES_PER_REFERENCES_READ) {
            match self.references(batch).await {
                Ok(read) => {
                    for (path, rows) in batch.iter().zip(read) {
                        attached.insert((*path).clone(), Ok(attach(&rows)?));
                    }
                }
                Err(crate::Error::Statement { .. }) => {
                    for path in batch {
                        let read = match self.references(std::slice::from_ref(path)).await {
                            Ok(mut read) => Ok(attach(&read.remove(0))?),
                            Err(e @ crate::Error::Statement { .. }) => {
                                Err(format!("POLICY_REFERENCES failed: {}", why(&e)))
                            }
                            Err(e) => return Err(format!("POLICY_REFERENCES failed: {}", why(&e))),
                        };
                        attached.insert((*path).clone(), read);
                    }
                }
                Err(e) => return Err(format!("POLICY_REFERENCES failed: {}", why(&e))),
            }
        }
        Ok(attached)
    }

    async fn references(
        &self,
        paths: &[&[Ident; 3]],
    ) -> Result<Vec<Vec<Vec<Option<String>>>>, crate::Error> {
        let names: Vec<String> = paths
            .iter()
            .map(|p| p.each_ref().map(quote).join("."))
            .collect();
        let selects: Vec<String> = paths
            .iter()
            .enumerate()
            .map(|(i, [database, ..])| {
                format!(
                    "SELECT {i} AS T, POLICY_DB, POLICY_SCHEMA, POLICY_NAME, POLICY_KIND, \
                     REF_COLUMN_NAME, POLICY_STATUS FROM TABLE({}.INFORMATION_SCHEMA.POLICY_REFERENCES(\
                     REF_ENTITY_NAME => ?, REF_ENTITY_DOMAIN => 'table'))",
                    quote(database)
                )
            })
            .collect();
        let bindings: Vec<&str> = names.iter().map(String::as_str).collect();
        let read = self
            .client
            .query_rows(&selects.join(" UNION ALL "), &bindings)
            .await?;
        if read.columns != REFERENCE_COLUMNS {
            return Err(crate::access_log::malformed(
                "POLICY_REFERENCES columns",
                &format!("{:?}", read.columns),
            ));
        }
        let mut per_table = vec![Vec::new(); paths.len()];
        for row in read.rows {
            let index = row
                .first()
                .and_then(|i| i.as_deref())
                .and_then(|i| i.parse::<usize>().ok())
                .filter(|i| *i < paths.len())
                .ok_or_else(|| {
                    crate::access_log::malformed("POLICY_REFERENCES row", &format!("{row:?}"))
                })?;
            per_table[index].push(row[1..].to_vec());
        }
        Ok(per_table)
    }

    async fn describe(&self, policy: &Policy) -> Result<Option<Vec<Option<String>>>, String> {
        let Some(kind) = policy.describe_kind() else {
            return Ok(None);
        };
        let sql = format!(
            "DESCRIBE {kind} {}",
            policy.path.each_ref().map(quote).join(".")
        );
        let rows = self
            .client
            .query_rows(&sql, &[])
            .await
            .map_err(|e| format!("DESCRIBE {kind} {} failed: {}", policy.label(), why(&e)))?;
        let shape = ["name", "signature", "return_type", "body"];
        match rows.rows.as_slice() {
            [row]
                if rows.columns.iter().map(String::as_str).eq(shape)
                    && row.first().and_then(Option::as_deref)
                        == Some(policy.path[2].0.as_str()) =>
            {
                Ok(Some(row.clone()))
            }
            _ => Err(format!(
                "unexpected DESCRIBE {kind} result for {}",
                policy.label()
            )),
        }
    }

    async fn row_access(
        &self,
        policy: &Policy,
        row: &[Option<String>],
    ) -> Result<RowAccess, String> {
        let mut hash = Sha256::new();
        for part in &row[1..] {
            let part = part.as_deref().unwrap_or_default().as_bytes();
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part);
        }
        let body_hash = hash.finalize().iter().map(|b| format!("{b:02x}")).collect();
        let policy_ref = TableRef {
            source: self.source.clone(),
            path: policy.path.to_vec(),
        };
        let classification = match classify(&policy_ref, row) {
            Err(Rejection::Shape(e)) => {
                return Err(format!("unexpected DESCRIBE ROW ACCESS POLICY result: {e}"));
            }
            Err(Rejection::Unclassifiable(reason)) => Classification::Unclassifiable { reason },
            Ok(body) => match self.mapping_tables(&body).await {
                Err(reason) => Classification::Unclassifiable { reason },
                Ok(mappings) => match body.confirm(&mappings.columns, &mappings.values) {
                    Err(e) => Classification::Unclassifiable {
                        reason: e.to_string(),
                    },
                    Ok(role_only) => Classification::RoleOnly {
                        roles: role_only.roles().clone(),
                        database_roles: role_only.database_roles().clone(),
                        tests_current_role: role_only.tests_current_role(),
                        mapping_tables: mappings.versions,
                    },
                },
            },
        };
        Ok(RowAccess {
            policy: policy_ref,
            body_hash,
            classification,
        })
    }

    async fn mapping_tables(&self, body: &crate::RoleOnlyBody) -> Result<Mappings, String> {
        let mut columns = BTreeMap::new();
        let mut values = BTreeMap::new();
        let mut versions = Vec::new();
        for table in body.mapping_tables() {
            let [database, schema, name] = match table.path.as_slice() {
                [d, s, n] => [d, s, n],
                _ => return Err(format!("{:?} is not a database.schema.table", table.path)),
            };
            let dotted = table
                .path
                .iter()
                .map(|p| p.0.as_str())
                .collect::<Vec<_>>()
                .join(".");
            let qualified = [database, schema, name].map(quote).join(".");
            let failed =
                |what: &str, e: crate::Error| format!("{what} of {dotted} failed: {}", why(&e));
            let like = format!(
                "SHOW TABLES LIKE {} IN SCHEMA {}.{}",
                crate::source::literal(&name.0),
                quote(database),
                quote(schema)
            );
            let listed = self
                .client
                .query_rows(&like, &[])
                .await
                .map_err(|e| failed("SHOW TABLES", e))?;
            let listed = metadata::parse_show_tables(&listed)
                .map_err(|e| format!("unexpected SHOW TABLES result: {e}"))?;
            let created_on = match listed
                .iter()
                .filter(|t| t.name == *name)
                .collect::<Vec<_>>()
                .as_slice()
            {
                [t] if t.unsupported_kind.is_none() => t.created_on,
                [t] => {
                    return Err(format!(
                        "{dotted} is a {}, not a plain table",
                        t.unsupported_kind.as_deref().unwrap_or_default()
                    ));
                }
                _ => return Err(format!("{dotted} is not a table the policy role can see")),
            };
            let attached = self
                .references(&[&[database.clone(), schema.clone(), name.clone()]])
                .await
                .map_err(|e| failed("POLICY_REFERENCES", e))?;
            if !attached[0].is_empty() {
                return Err(format!("{dotted} carries a policy of its own"));
            }
            let described = self
                .client
                .query_rows(&format!("DESCRIBE TABLE {qualified}"), &[])
                .await
                .map_err(|e| failed("DESCRIBE TABLE", e))?;
            columns.insert(
                table.clone(),
                describe_table(&described)
                    .map_err(|e| format!("unexpected DESCRIBE TABLE result for {dotted}: {e}"))?,
            );
            let at = server_now(&self.client).await.map_err(source_why)?;
            let path = [database, schema, name];
            let (_, before) = read_tokens(&self.client, at, &[path])
                .await
                .map_err(source_why)?;
            for column in body.name_columns().iter().filter(|c| c.table == *table) {
                let sql = format!("SELECT DISTINCT {} FROM {qualified}", quote(&column.column));
                let rows = self
                    .client
                    .query(&sql, &[])
                    .await
                    .map_err(|e| failed("reading role names", e))?;
                let names = rows
                    .into_iter()
                    .filter_map(|row| match row.as_slice() {
                        [value] => value.clone().map(Ok),
                        _ => Some(Err(format!(
                            "reading role names of {dotted} returned {} columns",
                            row.len()
                        ))),
                    })
                    .collect::<Result<BTreeSet<String>, String>>()?;
                values.insert(column.clone(), names);
            }
            let (_, after) = read_tokens(&self.client, at, &[path])
                .await
                .map_err(source_why)?;
            if before != after {
                return Err(format!("{dotted} changed while its role names were read"));
            }
            versions.push(MappingTable {
                table: table.clone(),
                created_on,
                change_token: before.into_iter().next().expect("one token per table"),
            });
        }
        Ok(Mappings {
            columns,
            values,
            versions,
        })
    }
}

fn sweeps_every_kind(held: &BTreeSet<String>) -> bool {
    Kind::ALL.iter().all(|kind| held.contains(&kind.apply()))
}

fn attach(rows: &[Vec<Option<String>>]) -> Result<Attached, String> {
    let mut attached = Attached::default();
    for row in rows {
        let unexpected = || format!("unexpected POLICY_REFERENCES row {row:?}");
        let [
            Some(database),
            Some(schema),
            Some(name),
            Some(kind),
            column,
            Some(status),
        ] = row.as_slice()
        else {
            return Err(unexpected());
        };
        let policy = Policy {
            kind: kind.clone(),
            path: [database, schema, name].map(|p| Ident(p.clone())),
        };
        match (kind.as_str(), column) {
            ("MASKING_POLICY" | "PROJECTION_POLICY", Some(column)) => {
                attached.excluded.insert(Ident(column.clone()));
            }
            ("MASKING_POLICY" | "PROJECTION_POLICY", None) => return Err(unexpected()),
            ("ROW_ACCESS_POLICY", _) if status == ACTIVE => {
                if attached.row_access.as_ref().is_some_and(|p| *p != policy) {
                    return Err(unexpected());
                }
                attached.row_access = Some(policy.clone());
            }
            _ => {
                attached.live.insert(policy.label());
            }
        }
        if !attached.policies.contains(&policy) {
            attached.policies.push(policy);
        }
    }
    Ok(attached)
}

fn describe_table(rows: &Rows) -> Result<TableColumns, String> {
    let index = |name: &str| {
        rows.columns
            .iter()
            .position(|c| c == name)
            .ok_or_else(|| format!("no column {name:?}"))
    };
    let (name, ty) = (index("name")?, index("type")?);
    rows.rows
        .iter()
        .map(|row| match (row.get(name), row.get(ty)) {
            (Some(Some(name)), Some(Some(ty))) => Ok((Ident(name.clone()), ty.clone())),
            _ => Err(format!("row {row:?}")),
        })
        .collect()
}

#[cfg(test)]
mod tests;

// Snowflake: the message of a failed statement can name the policy role, so it is left out.
fn why(e: &crate::Error) -> String {
    match e {
        crate::Error::Statement { code, .. } => format!("Snowflake error {code}"),
        crate::Error::Response { status, .. } if *status != 200 => {
            format!("unexpected response (HTTP {status})")
        }
        other => other.to_string(),
    }
}

fn source_why(e: SourceError) -> String {
    match e {
        SourceError::Snowflake(e) => why(&e),
        other => other.to_string(),
    }
}
