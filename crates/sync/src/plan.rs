use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use superheavy_controller::Layout;
use superheavy_core::selection::{
    Block, CostModel, Decision, FamilyDecision, Lists, Policy, Ratio, STOP_RATIO, Selected,
    Selection,
};
use superheavy_core::{Ident, Ineligible, SourceId, TableRef};
use superheavy_snowflake::{CreatedOnSibling, ListedTable, Window, parse_table_name, table_name};

use crate::scope::{Scope, ScopeApproval};

pub const DEFAULT_TOLERANCE_SECONDS: u64 = 300;
pub const TIGHTEST_TOLERANCE_SECONDS: u64 = 60;

fn default_tolerance() -> u64 {
    DEFAULT_TOLERANCE_SECONDS
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    pub generated_at: String,
    pub source: String,
    pub window: PlanWindow,
    pub cost_model: PlanCostModel,
    pub include: Vec<String>,
    pub exclude: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<Scope>,
    pub not_priced: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incomplete_sibling_census: Option<String>,
    pub tables: Vec<PlanTable>,
    pub families: Vec<PlanFamily>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PlanWindow {
    pub from: String,
    pub to: String,
    pub days: u32,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PlanCostModel {
    pub credit_price_usd: f64,
    pub sync_warehouse: String,
    pub credits_per_hour: f64,
    pub unload_bytes_per_second: f64,
    pub resume_minimum_seconds: f64,
    pub poll_interval_seconds: f64,
    pub stop_ratio: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TableDecision {
    Selected,
    NotSelected,
    Blocked,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PlanTable {
    pub table: String,
    pub created_on: Option<String>,
    pub decision: TableDecision,
    pub selected_for: Option<String>,
    pub not_eligible_because: Vec<String>,
    pub families: Vec<String>,
    pub removed_credits_per_day: f64,
    pub sync: Option<PlanSync>,
    pub ratio: Option<PlanRatio>,
    pub retention_days: Option<u32>,
    pub rows: Option<u64>,
    pub bytes: Option<u64>,
    pub layout: PlanLayout,
    pub approved: Option<Approval>,
    #[serde(default = "default_tolerance")]
    pub tolerance_seconds: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shares_created_on_with: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PlanSync {
    pub copies_per_day: f64,
    pub billed_seconds_per_copy: f64,
    pub credits_per_copy: f64,
    pub credits_per_day: f64,
    pub usd_per_day: f64,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum PlanRatio {
    Finite(f64),
    Unbounded(Unbounded),
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub enum Unbounded {
    #[serde(rename = "no added cost")]
    NoAddedCost,
}

impl From<Ratio> for PlanRatio {
    fn from(ratio: Ratio) -> Self {
        match ratio {
            Ratio::Finite(r) => PlanRatio::Finite(r),
            Ratio::NoAddedCost => PlanRatio::Unbounded(Unbounded::NoAddedCost),
        }
    }
}

impl std::fmt::Display for PlanRatio {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PlanRatio::Finite(r) => write!(f, "{r:.2}"),
            PlanRatio::Unbounded(_) => f.write_str("no added cost"),
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PlanLayout {
    pub sort_by: Vec<String>,
    pub index_on: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Approval {
    pub at: String,
    pub revision: String,
    pub created_on: String,
    pub selected_for: Option<String>,
    pub layout: PlanLayout,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FamilyOutcome {
    Picked,
    BelowRatio,
    OverCap,
    Blocked,
    Unsupported,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PlanFamily {
    pub id: String,
    pub tables: Vec<String>,
    pub queries: u64,
    pub removed_credits_per_day: f64,
    pub outcome: FamilyOutcome,
    pub order: Option<usize>,
    pub ratio: Option<PlanRatio>,
    pub sync_credits_per_day: Option<f64>,
    pub blocked_by: Vec<String>,
    pub unsupported_because: Vec<String>,
}

pub struct Inputs<'a> {
    pub generated_at: String,
    pub source: &'a SourceId,
    pub window: &'a Window,
    pub model: &'a CostModel,
    pub sync_warehouse: &'a str,
    pub lists: &'a Lists,
    pub listed: &'a BTreeMap<TableRef, ListedTable>,
    pub siblings: &'a Result<BTreeMap<TableRef, Vec<CreatedOnSibling>>, String>,
    pub unattributed_queries: u64,
}

fn names<'a>(tables: impl IntoIterator<Item = &'a TableRef>) -> Vec<String> {
    tables.into_iter().map(table_name).collect()
}

pub fn build(selection: &Selection, inputs: &Inputs) -> Plan {
    let model = inputs.model;
    let tables = selection
        .tables
        .iter()
        .map(|(table, choice)| {
            let listed = inputs.listed.get(table);
            let (decision, selected_for, not_eligible_because) = match &choice.decision {
                Decision::Selected(Selected::Included) => (
                    TableDecision::Selected,
                    Some("included".to_string()),
                    vec![],
                ),
                Decision::Selected(Selected::ForFamily(id)) => {
                    (TableDecision::Selected, Some(id.clone()), vec![])
                }
                Decision::NotSelected => (TableDecision::NotSelected, None, vec![]),
                Decision::Blocked(blocks) => (
                    TableDecision::Blocked,
                    None,
                    blocks.iter().flat_map(describe_block).collect(),
                ),
            };
            PlanTable {
                table: table_name(table),
                created_on: listed.map(|l| l.created_on.clone()),
                decision,
                selected_for,
                not_eligible_because,
                families: choice.families.clone(),
                removed_credits_per_day: choice.removed_credits_per_day,
                sync: choice.sync.map(|s| PlanSync {
                    copies_per_day: s.copies_per_day,
                    billed_seconds_per_copy: s.billed_seconds_per_copy,
                    credits_per_copy: s.credits_per_copy,
                    credits_per_day: s.credits_per_day,
                    usd_per_day: s.credits_per_day * model.credit_price_usd,
                }),
                ratio: choice.ratio.map(PlanRatio::from),
                retention_days: listed.map(|l| l.retention_days),
                rows: listed.map(|l| l.rows),
                bytes: listed.map(|l| l.bytes),
                layout: PlanLayout {
                    sort_by: choice.layout.sort_by.iter().map(|i| i.0.clone()).collect(),
                    index_on: choice.layout.index_on.iter().map(|i| i.0.clone()).collect(),
                },
                approved: None,
                tolerance_seconds: DEFAULT_TOLERANCE_SECONDS,
                shares_created_on_with: match decision {
                    TableDecision::Selected => inputs
                        .siblings
                        .iter()
                        .flat_map(|siblings| siblings.get(table))
                        .flatten()
                        .map(CreatedOnSibling::consequence)
                        .collect(),
                    TableDecision::NotSelected | TableDecision::Blocked => vec![],
                },
            }
        })
        .collect();
    let families = selection
        .families
        .iter()
        .map(|family| {
            let mut unsupported_because = Vec::new();
            let (outcome, order, ratio, sync, blocked_by) = match &family.decision {
                FamilyDecision::Picked {
                    order,
                    ratio,
                    added_sync_credits_per_day,
                } => (
                    FamilyOutcome::Picked,
                    Some(*order),
                    Some((*ratio).into()),
                    Some(*added_sync_credits_per_day),
                    vec![],
                ),
                FamilyDecision::BelowRatio {
                    ratio,
                    remaining_sync_credits_per_day,
                } => (
                    FamilyOutcome::BelowRatio,
                    None,
                    Some((*ratio).into()),
                    Some(*remaining_sync_credits_per_day),
                    vec![],
                ),
                FamilyDecision::OverBudget {
                    ratio,
                    remaining_sync_credits_per_day,
                } => (
                    FamilyOutcome::OverCap,
                    None,
                    Some((*ratio).into()),
                    Some(*remaining_sync_credits_per_day),
                    vec![],
                ),
                FamilyDecision::Blocked { tables } => {
                    (FamilyOutcome::Blocked, None, None, None, names(tables))
                }
                FamilyDecision::Unsupported { reasons } => {
                    unsupported_because.clone_from(reasons);
                    (FamilyOutcome::Unsupported, None, None, None, vec![])
                }
            };
            PlanFamily {
                id: family.id.clone(),
                tables: names(&family.tables),
                queries: family.queries,
                removed_credits_per_day: family.credits_per_day,
                outcome,
                order,
                ratio,
                sync_credits_per_day: sync,
                blocked_by,
                unsupported_because,
            }
        })
        .collect();
    Plan {
        generated_at: inputs.generated_at.clone(),
        source: inputs.source.0.clone(),
        window: PlanWindow {
            from: inputs.window.from.clone(),
            to: inputs.window.to.clone(),
            days: inputs.window.days,
        },
        cost_model: PlanCostModel {
            credit_price_usd: model.credit_price_usd,
            sync_warehouse: inputs.sync_warehouse.to_string(),
            credits_per_hour: model.credits_per_hour,
            unload_bytes_per_second: model.unload_bytes_per_second,
            resume_minimum_seconds: model.resume_minimum_seconds,
            poll_interval_seconds: model.poll_interval_seconds,
            stop_ratio: STOP_RATIO,
        },
        include: names(&inputs.lists.include),
        exclude: names(&inputs.lists.exclude),
        scope: None,
        not_priced: not_priced(model, inputs.unattributed_queries),
        incomplete_sibling_census: inputs.siblings.as_ref().err().cloned(),
        tables,
        families,
    }
}

fn not_priced(model: &CostModel, unattributed_queries: u64) -> Vec<String> {
    vec![
        "Removed credits are each family's attributed compute and cloud-services credits. They \
         are an upper bound: no warehouse replay yet models idle time, auto-suspend or resume \
         minimums, so removing reads from a warehouse that stays up for other work can save \
         less, down to nothing."
            .into(),
        "Every read of a family is assumed to be answered by Superheavy; the share that would \
         find the copy too stale for its tolerance is not modelled yet."
            .into(),
        "Cloud-services credits are billed only above 10% of the day's warehouse credits; they \
         are counted in full."
            .into(),
        format!(
            "{unattributed_queries} reads had no attributed compute credits (reads of about \
             100 ms or less, or newer than the attribution history) and count as zero."
        ),
        format!(
            "Each copy is priced as its own warehouse resume, unloading {:.0} GB a minute (one \
             X-Small measurement, used for every size). Copies batched into one resume cost \
             less; the warehouse's idle time before it suspends and the first full copy are not \
             priced.",
            model.unload_bytes_per_second * 60.0 / 1e9
        ),
        "AWS storage, requests and the worker time that rewrites each copy are not priced.".into(),
        "Policies of the selected tables are read live; the account usage views that narrow the candidates lag the account by up to two hours, so a policy set since can leave a table out.".into(),
        "Eligibility here covers the kind of object; column types and values are checked when \
         a table is first copied."
            .into(),
    ]
}

pub(crate) fn describe_block(block: &Block) -> Vec<String> {
    match block {
        Block::Excluded => vec!["on the exclude list".into()],
        Block::OutsideScope => vec!["outside the scope".into()],
        Block::Unlisted => vec!["not listed by SHOW TABLES for this role".into()],
        Block::Policy(Policy::Protected(names)) => {
            names.iter().map(|n| format!("protected by {n}")).collect()
        }
        Block::Policy(Policy::Unreadable(reason)) => {
            vec![format!("policies could not be read: {reason}")]
        }
        Block::Policy(Policy::None | Policy::Enforced(_)) => vec![],
        Block::Ineligible(reasons) => reasons.iter().map(describe_ineligible).collect(),
    }
}

fn describe_ineligible(reason: &Ineligible) -> String {
    match reason {
        Ineligible::Precision { column, detail } => format!("column {}: {detail}", column.0),
        Ineligible::Collation { column, collation } => {
            format!("column {} compares with collation {collation}", column.0)
        }
        Ineligible::UnsupportedType {
            column,
            source_type,
        } => format!("column {} has type {source_type}", column.0),
        Ineligible::UnsupportedObject { kind } => format!("{kind} is not copied"),
        Ineligible::CaseCollision { columns } => format!(
            "columns {} differ only in letter case",
            columns
                .iter()
                .map(|c| c.0.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

impl Plan {
    pub fn approved(&self) -> Result<BTreeMap<TableRef, Layout>, String> {
        let source = SourceId(self.source.clone());
        let idents = |names: &[String]| names.iter().map(|n| Ident(n.clone())).collect();
        self.tables
            .iter()
            .filter_map(|t| t.approved.as_ref().map(|a| (&t.table, &a.layout)))
            .map(|(name, layout)| {
                let table = parse_table_name(&source, name).map_err(|e| format!("{name}: {e}"))?;
                let layout = Layout {
                    sort: idents(&layout.sort_by),
                    index: idents(&layout.index_on),
                };
                Ok((table, layout))
            })
            .collect()
    }

    pub fn lists(&self, source: &SourceId) -> Result<Lists, String> {
        let parse = |names: &[String]| {
            names
                .iter()
                .map(|n| parse_table_name(source, n).map_err(|e| format!("{n}: {e}")))
                .collect::<Result<BTreeSet<_>, _>>()
        };
        Ok(Lists {
            include: parse(&self.include)?,
            exclude: parse(&self.exclude)?,
        })
    }

    pub fn carry_approvals(&mut self, previous: &Plan) -> Vec<String> {
        let mut dropped = Vec::new();
        for old in &previous.tables {
            if let Some(table) = self.tables.iter_mut().find(|t| t.table == old.table) {
                table.tolerance_seconds = old.tolerance_seconds;
            }
            let Some(approval) = &old.approved else {
                continue;
            };
            match self.tables.iter_mut().find(|t| t.table == old.table) {
                Some(table)
                    if table.decision == TableDecision::Selected
                        && table.created_on.as_ref() == Some(&approval.created_on)
                        && table.selected_for == approval.selected_for
                        && table.layout == approval.layout =>
                {
                    table.approved = Some(approval.clone());
                }
                _ => dropped.push(old.table.clone()),
            }
        }
        dropped
    }

    pub fn poll_every(&self, configured: Duration) -> Result<Duration, String> {
        match self
            .tables
            .iter()
            .find(|t| t.approved.is_some() && t.tolerance_seconds < TIGHTEST_TOLERANCE_SECONDS)
        {
            Some(table) => Err(format!(
                "{}: tolerance_seconds is {}; set it to at least {TIGHTEST_TOLERANCE_SECONDS}, or plan again with --exclude {} to serve it from Snowflake only",
                table.table, table.tolerance_seconds, table.table
            )),
            None => Ok(self.poll_every_ignoring_refused(configured)),
        }
    }

    pub fn poll_every_ignoring_refused(&self, configured: Duration) -> Duration {
        self.tables
            .iter()
            .filter(|t| t.approved.is_some() && t.tolerance_seconds >= TIGHTEST_TOLERANCE_SECONDS)
            .map(|t| Duration::from_secs(t.tolerance_seconds) / 3)
            .fold(configured, Duration::min)
    }

    pub fn approve(&mut self, names: &[String], at: &str, revision: &str) -> Result<(), String> {
        let mut approvals = Vec::new();
        for name in names {
            let Some(index) = self.tables.iter().position(|t| &t.table == name) else {
                return Err(format!("{name} is not in the plan"));
            };
            let table = &self.tables[index];
            if table.decision != TableDecision::Selected || !table.not_eligible_because.is_empty() {
                return Err(format!(
                    "{name} is not selected; add it with --include and plan again"
                ));
            }
            let Some(created_on) = table.created_on.clone() else {
                return Err(format!("{name} has no recorded identity"));
            };
            approvals.push((index, created_on));
        }
        for (index, created_on) in approvals {
            let table = &mut self.tables[index];
            table.approved = Some(Approval {
                at: at.to_string(),
                revision: revision.to_string(),
                created_on,
                selected_for: table.selected_for.clone(),
                layout: table.layout.clone(),
            });
        }
        Ok(())
    }

    pub fn approve_scope(&mut self, at: &str, revision: &str) -> Result<Vec<String>, String> {
        if self.scope.is_none() {
            return Err(
                "the plan has no scope; name the tables to approve, or plan again with --scope"
                    .into(),
            );
        }
        let selected: Vec<String> = self
            .tables
            .iter()
            .filter(|t| t.decision == TableDecision::Selected)
            .map(|t| t.table.clone())
            .collect();
        self.approve(&selected, at, revision)?;
        if let Some(scope) = &mut self.scope {
            scope.approved = Some(ScopeApproval {
                at: at.to_string(),
                revision: revision.to_string(),
            });
        }
        Ok(selected)
    }

    pub fn summary(&self, dropped_approvals: &[String]) -> String {
        use std::fmt::Write as _;
        let price = self.cost_model.credit_price_usd;
        let selected: Vec<&PlanTable> = self
            .tables
            .iter()
            .filter(|t| t.decision == TableDecision::Selected)
            .collect();
        let sync: f64 = selected
            .iter()
            .filter_map(|t| t.sync.as_ref())
            .map(|s| s.credits_per_day)
            .fold(0.0, |total, x| total + x);
        let count = |outcome: FamilyOutcome| {
            self.families
                .iter()
                .filter(|f| f.outcome == outcome)
                .count()
        };
        let removed: f64 = self
            .families
            .iter()
            .filter(|f| f.outcome == FamilyOutcome::Picked)
            .map(|f| f.removed_credits_per_day)
            .fold(0.0, |total, x| total + x);

        let mut out = String::new();
        let _ = writeln!(
            out,
            "Plan for {}: reads from {} to {} ({} days)",
            self.source, self.window.from, self.window.to, self.window.days
        );
        if let Some(scope) = &self.scope {
            let _ = writeln!(
                out,
                "Scope: {}. {}",
                scope.describe(),
                scope
                    .approved
                    .as_ref()
                    .map_or("Not approved.".into(), |a| format!("Approved {}.", a.at)),
            );
        }
        let _ = writeln!(
            out,
            "{} tables selected, {} approved. Sync about {:.4} credits/day (USD {:.2}); removes up to {:.4} credits/day (USD {:.2}).",
            selected.len(),
            selected.iter().filter(|t| t.approved.is_some()).count(),
            sync,
            sync * price,
            removed,
            removed * price,
        );
        let _ = writeln!(
            out,
            "Families: {} picked, {} below the ratio of {}, {} over the daily cap, {} blocked, {} unsupported ({} with incomplete lineage).",
            count(FamilyOutcome::Picked),
            count(FamilyOutcome::BelowRatio),
            self.cost_model.stop_ratio,
            count(FamilyOutcome::OverCap),
            count(FamilyOutcome::Blocked),
            count(FamilyOutcome::Unsupported),
            self.families
                .iter()
                .filter(|f| f
                    .unsupported_because
                    .iter()
                    .any(|r| r.contains("no access-history lineage")))
                .count(),
        );
        if let Some(reason) = &self.incomplete_sibling_census {
            let _ = writeln!(
                out,
                "\nThe tables sharing each selected table's created_on are unknown, so a selected \
                 table may never be copied: {reason}"
            );
        }
        let _ = writeln!(out, "\nSelected:");
        for table in &selected {
            let _ = writeln!(
                out,
                "  {}  ratio {}  removes {:.6}/day  sync {:.6}/day  retention {} d  tolerance {} s  {}",
                table.table,
                table.ratio.map_or("-".into(), |r| r.to_string()),
                table.removed_credits_per_day,
                table.sync.as_ref().map_or(0.0, |s| s.credits_per_day),
                table.retention_days.map_or("?".into(), |d| d.to_string()),
                table.tolerance_seconds,
                table
                    .approved
                    .as_ref()
                    .map_or("not approved".into(), |a| format!("approved {}", a.at)),
            );
            let _ = writeln!(
                out,
                "      sort by [{}], index on [{}]",
                table.layout.sort_by.join(", "),
                table.layout.index_on.join(", ")
            );
            for sibling in &table.shares_created_on_with {
                let _ = writeln!(out, "      shares created_on with {sibling}");
            }
        }
        let mut short: Vec<&PlanFamily> = self
            .families
            .iter()
            .filter(|f| f.outcome == FamilyOutcome::BelowRatio && f.removed_credits_per_day > 0.0)
            .collect();
        short.sort_by(|a, b| {
            b.removed_credits_per_day
                .total_cmp(&a.removed_credits_per_day)
        });
        let _ = writeln!(
            out,
            "\nFamilies with savings that do not pay ({}, largest first):",
            short.len()
        );
        for family in short.iter().take(10) {
            let _ = writeln!(
                out,
                "  {}  removes {:.6}/day  needs {:.6} sync credits/day  ratio {}  [{}]",
                family.id,
                family.removed_credits_per_day,
                family.sync_credits_per_day.unwrap_or(0.0),
                family.ratio.map_or("-".into(), |r| r.to_string()),
                family.tables.join(", "),
            );
        }
        let mut blocked: BTreeMap<&str, usize> = BTreeMap::new();
        for table in self
            .tables
            .iter()
            .filter(|t| t.decision == TableDecision::Blocked)
        {
            for reason in &table.not_eligible_because {
                *blocked.entry(reason).or_default() += 1;
            }
        }
        let _ = writeln!(out, "\nBlocked tables by reason:");
        for (reason, n) in &blocked {
            let _ = writeln!(out, "  {n:>5}  {reason}");
        }
        if !dropped_approvals.is_empty() {
            let _ = writeln!(
                out,
                "\nApprovals dropped because the table was recreated, changed or is no longer selected: {}",
                dropped_approvals.join(", ")
            );
        }
        let _ = writeln!(out, "\nNot priced:");
        for note in &self.not_priced {
            let _ = writeln!(out, "  - {note}");
        }
        let _ = match &self.scope {
            None => writeln!(
                out,
                "\nNothing is mirrored until approved: superheavy sync approve --revision <revision> <table>..."
            ),
            Some(scope) if scope.approved.is_none() => writeln!(
                out,
                "\nNothing is copied until the scope is approved: superheavy sync approve --revision <revision>"
            ),
            Some(_) => {
                let waiting: Vec<&str> = selected
                    .iter()
                    .filter(|t| t.approved.is_none())
                    .map(|t| t.table.as_str())
                    .collect();
                if waiting.is_empty() {
                    Ok(())
                } else {
                    writeln!(
                        out,
                        "\nSelected since the scope was approved; sync run copies them within the daily cap, and tables pinned with --include even past it: {}",
                        waiting.join(", ")
                    )
                }
            }
        };
        let _ = writeln!(
            out,
            "A table's tolerance_seconds in the plan file sets how stale it may be and still be served, {DEFAULT_TOLERANCE_SECONDS} by default and at least {TIGHTEST_TOLERANCE_SECONDS}; run shortens the poll interval to a third of the tightest approved tolerance, and the next plan prices copies at that interval."
        );
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use superheavy_core::Ident;
    use superheavy_core::selection::{Family, PredicateColumn, TableFacts, select};

    fn source() -> SourceId {
        SourceId("acct".into())
    }

    fn t(name: &str) -> TableRef {
        parse_table_name(&source(), name).unwrap()
    }

    fn listed(name: &str, created_on: &str, bytes: u64) -> (TableRef, ListedTable) {
        (
            t(name),
            ListedTable {
                table: t(name),
                created_on: created_on.into(),
                rows: 10,
                bytes,
                retention_days: 1,
                ineligible: Vec::new(),
            },
        )
    }

    fn sibling(name: &str, dropped: bool, refuses_every_copy: bool) -> CreatedOnSibling {
        CreatedOnSibling {
            table: t(name),
            dropped,
            refuses_every_copy,
        }
    }

    fn plan(created_on_a: &str) -> Plan {
        plan_with_siblings(
            created_on_a,
            &Ok(BTreeMap::from([
                (
                    t("DB.S.A"),
                    vec![
                        sibling("DB.CLONE.A", false, false),
                        sibling("DB.TWIN.A", false, true),
                        sibling("DB.OLD.A", true, true),
                    ],
                ),
                (t("DB.S.P"), vec![sibling("DB.CLONE.P", false, false)]),
            ])),
        )
    }

    fn plan_with_siblings(
        created_on_a: &str,
        siblings: &Result<BTreeMap<TableRef, Vec<CreatedOnSibling>>, String>,
    ) -> Plan {
        let model = CostModel {
            credit_price_usd: 4.0,
            credits_per_hour: 1.0,
            unload_bytes_per_second: 22e9 / 60.0,
            resume_minimum_seconds: 60.0,
            poll_interval_seconds: 20.0,
        };
        let families = vec![
            Family {
                id: "join".into(),
                tables: [t("DB.S.A"), t("DB.S.B")].into(),
                queries: 3,
                credits: 2.0,
                predicates: vec![PredicateColumn {
                    table: t("DB.S.A"),
                    column: Ident("ID".into()),
                    point_lookup: true,
                }],
                unsupported: vec![],
            },
            Family {
                id: "masked".into(),
                tables: [t("DB.S.P")].into(),
                queries: 1,
                credits: 5.0,
                predicates: vec![],
                unsupported: vec![],
            },
            Family {
                id: "view".into(),
                tables: [t("DB.S.A")].into(),
                queries: 4,
                credits: 9.0,
                predicates: vec![],
                unsupported: vec!["reads View DB.S.V directly".into()],
            },
        ];
        let listed: BTreeMap<_, _> = [
            listed("DB.S.A", created_on_a, 1_000_000_000),
            listed("DB.S.B", "b0", 1_000_000_000),
            listed("DB.S.P", "p0", 0),
        ]
        .into();
        let facts: Vec<TableFacts> = listed
            .values()
            .map(|l| TableFacts {
                table: l.table.clone(),
                bytes: l.bytes,
                writes: 24,
                policy: if l.table == t("DB.S.P") {
                    Policy::Protected(vec!["masking policy DB.S.MP".into()])
                } else {
                    Policy::None
                },
                ineligible: vec![],
            })
            .collect();
        let selection = select(&families, &facts, &Lists::default(), &model, 1.0);
        build(
            &selection,
            &Inputs {
                generated_at: "2026-12-04T00:00:00Z".into(),
                source: &source(),
                window: &Window {
                    from: "2026-12-03T00:00:00.000Z".into(),
                    to: "2026-12-04T00:00:00.000Z".into(),
                    days: 1,
                },
                model: &model,
                sync_warehouse: "SYNC_WH",
                lists: &Lists::default(),
                listed: &listed,
                siblings,
                unattributed_queries: 7,
            },
        )
    }

    #[test]
    fn a_selected_table_lists_the_tables_that_share_its_created_on() {
        let plan = plan("a0");
        let expected = [
            "DB.CLONE.A: a copy written to during its run is refused and retried",
            "DB.TWIN.A: this table will not be copied until a write separates it from DB.TWIN.A",
            "DB.OLD.A (dropped): this table will not be copied until the dropped table is purged",
        ];
        assert_eq!(table(&plan, "DB.S.A").shares_created_on_with, expected);
        assert!(table(&plan, "DB.S.B").shares_created_on_with.is_empty());
        assert_eq!(table(&plan, "DB.S.P").decision, TableDecision::Blocked);
        assert!(table(&plan, "DB.S.P").shares_created_on_with.is_empty());
        let summary = plan.summary(&[]);
        for line in expected {
            assert!(
                summary.contains(&format!("      shares created_on with {line}\n")),
                "{summary}"
            );
        }
        assert!(plan.incomplete_sibling_census.is_none());
        let mut json: serde_json::Value = serde_json::to_value(&plan).unwrap();
        assert!(json["tables"][1].get("shares_created_on_with").is_none());
        for table in json["tables"].as_array_mut().unwrap() {
            table
                .as_object_mut()
                .unwrap()
                .remove("shares_created_on_with");
        }
        let earlier: Plan = serde_json::from_value(json).unwrap();
        assert!(
            earlier
                .tables
                .iter()
                .all(|t| t.shares_created_on_with.is_empty())
        );
    }

    #[test]
    fn an_incomplete_census_is_reported_in_the_plan() {
        let reason = "SHOW SCHEMAS IN ACCOUNT returned 10000 rows";
        let plan = plan_with_siblings("a0", &Err(reason.into()));
        assert_eq!(plan.incomplete_sibling_census.as_deref(), Some(reason));
        assert!(
            plan.summary(&[]).contains(&format!(
                "The tables sharing each selected table's created_on are unknown, so a selected \
                 table may never be copied: {reason}"
            )),
            "{}",
            plan.summary(&[])
        );
        let json = serde_json::to_value(&plan).unwrap();
        assert_eq!(json["incomplete_sibling_census"], reason);
        assert!(
            plan.tables
                .iter()
                .all(|t| t.shares_created_on_with.is_empty())
        );
    }

    fn table<'a>(plan: &'a Plan, name: &str) -> &'a PlanTable {
        plan.tables.iter().find(|t| t.table == name).expect(name)
    }

    #[test]
    fn the_plan_lists_each_table_with_its_cost_reasons_and_layout() {
        let plan = plan("a0");
        let a = table(&plan, "DB.S.A");
        assert_eq!(a.decision, TableDecision::Selected);
        assert_eq!(a.selected_for.as_deref(), Some("join"));
        assert_eq!(a.families, ["join", "view"]);
        assert_eq!(a.removed_credits_per_day, 1.0);
        let sync = a.sync.as_ref().unwrap();
        assert!((sync.credits_per_day - 0.4).abs() < 1e-12);
        assert!((sync.usd_per_day - 1.6).abs() < 1e-12);
        assert!(matches!(a.ratio, Some(PlanRatio::Finite(r)) if (r - 2.5).abs() < 1e-12));
        assert_eq!(a.layout.index_on, ["ID"]);
        assert_eq!(a.retention_days, Some(1));
        assert_eq!(a.approved, None);

        let p = table(&plan, "DB.S.P");
        assert_eq!(p.decision, TableDecision::Blocked);
        assert_eq!(
            p.not_eligible_because,
            ["protected by masking policy DB.S.MP"]
        );
        let view = plan.families.iter().find(|f| f.id == "view").unwrap();
        assert_eq!(view.outcome, FamilyOutcome::Unsupported);
        assert_eq!(view.unsupported_because, ["reads View DB.S.V directly"]);
        assert_eq!(view.ratio, None);
        let masked = plan.families.iter().find(|f| f.id == "masked").unwrap();
        assert_eq!(masked.outcome, FamilyOutcome::Blocked);
        assert_eq!(masked.blocked_by, ["DB.S.P"]);
        assert!(plan.not_priced.iter().any(|n| n.starts_with("7 reads")));
        assert!(plan.not_priced.iter().any(|n| n.contains("22 GB a minute")));
    }

    #[test]
    fn the_plan_round_trips_through_json_with_unbounded_ratios() {
        let mut plan = plan("a0");
        plan.tables[0].ratio = Some(Ratio::NoAddedCost.into());
        let text = serde_json::to_string_pretty(&plan).unwrap();
        assert!(text.contains("\"no added cost\""), "{text}");
        assert_eq!(serde_json::from_str::<Plan>(&text).unwrap(), plan);
    }

    #[test]
    fn approval_needs_a_selected_table_and_survives_a_replan_only_with_the_same_identity() {
        let mut first = plan("a0");
        assert!(first.approve(&["DB.S.P".into()], "t1", "r1").is_err());
        assert!(
            first
                .approve(&["DB.S.A".into(), "DB.S.NOPE".into()], "t1", "r1")
                .is_err()
        );
        assert_eq!(table(&first, "DB.S.A").approved, None);
        first
            .approve(&["DB.S.A".into(), "DB.S.B".into()], "t1", "r1")
            .unwrap();
        let a = table(&first, "DB.S.A");
        assert_eq!(
            a.approved,
            Some(Approval {
                at: "t1".into(),
                revision: "r1".into(),
                created_on: "a0".into(),
                selected_for: a.selected_for.clone(),
                layout: a.layout.clone(),
            })
        );

        let mut same = plan("a0");
        assert!(same.carry_approvals(&first).is_empty());
        assert!(table(&same, "DB.S.A").approved.is_some());

        let mut recreated = plan("a1");
        assert_eq!(recreated.carry_approvals(&first), ["DB.S.A"]);
        assert_eq!(table(&recreated, "DB.S.A").approved, None);
        assert_eq!(
            table(&recreated, "DB.S.B")
                .approved
                .as_ref()
                .map(|a| a.at.as_str()),
            Some("t1")
        );
        assert!(
            recreated
                .summary(&["DB.S.A".into()])
                .contains("Approvals dropped")
        );
    }

    fn set_tolerance(plan: &mut Plan, name: &str, seconds: u64) {
        plan.tables
            .iter_mut()
            .find(|t| t.table == name)
            .unwrap()
            .tolerance_seconds = seconds;
    }

    #[test]
    fn approved_tables_poll_every_third_of_the_tightest_tolerance_or_the_configured_interval() {
        let minute = Duration::from_secs(60);
        let mut plan = plan("a0");
        assert_eq!(table(&plan, "DB.S.A").tolerance_seconds, 300);
        assert_eq!(plan.poll_every(minute), Ok(minute));
        set_tolerance(&mut plan, "DB.S.A", 60);
        assert_eq!(plan.poll_every(minute), Ok(minute));
        plan.approve(&["DB.S.A".into(), "DB.S.B".into()], "t1", "r1")
            .unwrap();
        assert_eq!(plan.poll_every(minute), Ok(Duration::from_secs(20)));
        set_tolerance(&mut plan, "DB.S.A", 300);
        set_tolerance(&mut plan, "DB.S.B", 90);
        assert_eq!(plan.poll_every(minute), Ok(Duration::from_secs(30)));
        set_tolerance(&mut plan, "DB.S.B", 180);
        assert_eq!(plan.poll_every(minute), Ok(minute));
        set_tolerance(&mut plan, "DB.S.B", 100);
        assert_eq!(
            plan.poll_every(minute),
            Ok(Duration::from_nanos(33_333_333_333))
        );
        assert_eq!(
            plan.poll_every(Duration::from_secs(10)),
            Ok(Duration::from_secs(10))
        );
        set_tolerance(&mut plan, "DB.S.B", 59);
        assert_eq!(
            plan.poll_every(minute),
            Err(
                "DB.S.B: tolerance_seconds is 59; set it to at least 60, or plan again with --exclude DB.S.B to serve it from Snowflake only"
                    .into()
            )
        );
    }

    #[test]
    fn a_replan_keeps_each_tolerance_and_a_plan_without_one_reads_as_five_minutes() {
        let mut first = plan("a0");
        first.approve(&["DB.S.A".into()], "t1", "r1").unwrap();
        set_tolerance(&mut first, "DB.S.A", 120);
        set_tolerance(&mut first, "DB.S.B", 60);
        let mut recreated = plan("a1");
        assert_eq!(recreated.carry_approvals(&first), ["DB.S.A"]);
        assert_eq!(table(&recreated, "DB.S.A").tolerance_seconds, 120);
        assert_eq!(table(&recreated, "DB.S.B").tolerance_seconds, 60);
        assert_eq!(table(&recreated, "DB.S.P").tolerance_seconds, 300);

        let mut json = serde_json::to_value(&first).unwrap();
        for table in json["tables"].as_array_mut().unwrap() {
            table.as_object_mut().unwrap().remove("tolerance_seconds");
        }
        let old: Plan = serde_json::from_value(json).unwrap();
        assert!(old.tables.iter().all(|t| t.tolerance_seconds == 300));
    }

    #[test]
    fn an_approved_tolerance_under_a_minute_is_refused_and_points_to_the_exclude_list() {
        let mut plan = plan("a0");
        plan.approve(&["DB.S.A".into(), "DB.S.B".into()], "t1", "r1")
            .unwrap();
        set_tolerance(&mut plan, "DB.S.B", 90);
        for bad in [0, 1, 59] {
            set_tolerance(&mut plan, "DB.S.A", bad);
            assert_eq!(
                plan.poll_every(Duration::from_secs(60)),
                Err(format!(
                    "DB.S.A: tolerance_seconds is {bad}; set it to at least 60, or plan again with --exclude DB.S.A to serve it from Snowflake only"
                ))
            );
        }
    }

    #[test]
    fn tolerances_survive_json_and_replans_and_only_approved_ones_set_the_cadence() {
        let minute = Duration::from_secs(60);
        let mut empty = plan("a0");
        empty.tables.clear();
        assert_eq!(empty.poll_every(minute), Ok(minute));

        let mut original = plan("a0");
        original.approve(&["DB.S.A".into()], "t1", "r1").unwrap();
        let mut legacy = serde_json::to_value(&original).unwrap();
        for entry in legacy["tables"].as_array_mut().unwrap() {
            entry.as_object_mut().unwrap().remove("tolerance_seconds");
        }
        let decoded: Plan = serde_json::from_value(legacy).unwrap();
        assert_eq!(decoded, original);
        assert_eq!(
            decoded.poll_every(Duration::from_secs(600)),
            Ok(Duration::from_secs(100))
        );

        set_tolerance(&mut original, "DB.S.A", 61);
        set_tolerance(&mut original, "DB.S.B", 0);
        let json = serde_json::to_string(&original).unwrap();
        let round_trip: Plan = serde_json::from_str(&json).unwrap();
        assert_eq!(round_trip, original);
        assert_eq!(
            round_trip.poll_every(minute),
            Ok(Duration::from_nanos(20_333_333_333))
        );
        let mut same = plan("a0");
        assert!(same.carry_approvals(&round_trip).is_empty());
        assert_eq!(same.poll_every(minute), round_trip.poll_every(minute));
        assert_eq!(table(&same, "DB.S.B").tolerance_seconds, 0);
        let mut recreated = plan("a1");
        assert_eq!(recreated.carry_approvals(&round_trip), ["DB.S.A"]);
        assert_eq!(table(&recreated, "DB.S.A").tolerance_seconds, 61);
        assert_eq!(recreated.poll_every(minute), Ok(minute));
    }

    const MINUTE: Duration = Duration::from_secs(60);

    fn plan_of(names: &[&str], writes_per_day: u64, poll: f64) -> Plan {
        let model = CostModel {
            credit_price_usd: 4.0,
            credits_per_hour: 1.0,
            unload_bytes_per_second: 22e9 / 60.0,
            resume_minimum_seconds: 60.0,
            poll_interval_seconds: poll,
        };
        let families: Vec<Family> = names
            .iter()
            .map(|n| Family {
                id: format!("reads_{n}"),
                tables: [t(n)].into(),
                queries: 1_000,
                credits: 100_000.0,
                predicates: vec![],
                unsupported: vec![],
            })
            .collect();
        let listed: BTreeMap<TableRef, ListedTable> =
            names.iter().map(|n| listed(n, "c0", 1_000)).collect();
        let facts: Vec<TableFacts> = names
            .iter()
            .map(|n| TableFacts {
                table: t(n),
                bytes: 1_000,
                writes: writes_per_day,
                policy: Policy::None,
                ineligible: vec![],
            })
            .collect();
        let lists = Lists::default();
        let selection = select(&families, &facts, &lists, &model, 1.0);
        build(
            &selection,
            &Inputs {
                generated_at: "now".into(),
                source: &source(),
                window: &Window {
                    from: "f".into(),
                    to: "t".into(),
                    days: 1,
                },
                model: &model,
                sync_warehouse: "WH",
                lists: &lists,
                listed: &listed,
                siblings: &Ok(Default::default()),
                unattributed_queries: 0,
            },
        )
    }

    fn with_raw_tolerance(raw: &str) -> Result<Plan, String> {
        let plan = plan_of(&["DB.S.A"], 1, 60.0);
        let mut json = serde_json::to_value(&plan).unwrap();
        json["tables"][0]["tolerance_seconds"] = serde_json::from_str(raw).unwrap();
        serde_json::from_value(json).map_err(|e| e.to_string())
    }

    #[test]
    fn pricing_skips_a_refused_tolerance_and_keeps_the_accepted_ones() {
        let mut plan = plan_of(&["DB.S.A", "DB.S.B"], 1, 60.0);
        plan.approve(&["DB.S.A".into(), "DB.S.B".into()], "t", "r")
            .unwrap();
        set_tolerance(&mut plan, "DB.S.A", 0);
        set_tolerance(&mut plan, "DB.S.B", 90);
        assert!(plan.poll_every(MINUTE).is_err());
        assert_eq!(
            plan.poll_every_ignoring_refused(MINUTE),
            Duration::from_secs(30)
        );
    }

    #[test]
    fn malformed_tolerances_fail_to_parse_instead_of_defaulting() {
        for raw in ["null", "-1", "59.5", "\"60\"", "18446744073709551616"] {
            assert!(with_raw_tolerance(raw).is_err(), "{raw} parsed");
        }
        let max = with_raw_tolerance("18446744073709551615").unwrap();
        assert_eq!(max.tables[0].tolerance_seconds, u64::MAX);
    }

    #[test]
    fn huge_and_unapproved_tolerances_leave_the_configured_poll() {
        let mut plan = plan_of(&["DB.S.A", "DB.S.B"], 1, 60.0);
        set_tolerance(&mut plan, "DB.S.A", 0);
        set_tolerance(&mut plan, "DB.S.B", 1);
        assert_eq!(plan.poll_every(MINUTE), Ok(MINUTE));
        plan.approve(&["DB.S.B".into()], "t", "r").unwrap();
        set_tolerance(&mut plan, "DB.S.B", u64::MAX);
        assert_eq!(plan.poll_every(MINUTE), Ok(MINUTE));
        assert_eq!(
            plan.poll_every(Duration::from_secs(86_400)),
            Ok(Duration::from_secs(86_400))
        );
    }

    #[test]
    fn a_third_of_the_tolerance_keeps_nanoseconds_and_never_rounds_up() {
        let mut plan = plan_of(&["DB.S.A"], 1, 60.0);
        plan.approve(&["DB.S.A".into()], "t", "r").unwrap();
        for (tolerance, secs, nanos) in [
            (60, 20, 0),
            (61, 20, 333_333_333),
            (62, 20, 666_666_666),
            (179, 59, 666_666_666),
            (180, 60, 0),
            (181, 60, 0),
        ] {
            set_tolerance(&mut plan, "DB.S.A", tolerance);
            let every = plan.poll_every(MINUTE).unwrap();
            assert_eq!(every, Duration::new(secs, nanos), "tolerance {tolerance}");
            assert!(
                every * 3 <= Duration::from_secs(tolerance),
                "tolerance {tolerance}"
            );
        }
        set_tolerance(&mut plan, "DB.S.A", 60);
        assert_eq!(
            plan.poll_every(Duration::from_secs(19)),
            Ok(Duration::from_secs(19))
        );
    }

    #[test]
    fn a_table_missing_from_one_replan_comes_back_at_the_default_tolerance() {
        let mut first = plan_of(&["DB.S.A", "DB.S.B"], 1, 60.0);
        set_tolerance(&mut first, "DB.S.A", 60);
        let mut gap = plan_of(&["DB.S.B"], 1, 60.0);
        gap.carry_approvals(&first);
        let mut back = plan_of(&["DB.S.A", "DB.S.B"], 1, 60.0);
        back.carry_approvals(&gap);
        assert_eq!(table(&back, "DB.S.A").tolerance_seconds, 300);
    }

    #[test]
    fn copies_priced_at_the_interval_a_tightened_table_polls_at_reach_one_per_poll() {
        let mut first = plan_of(&["DB.S.A", "DB.S.B"], 10_000, 60.0);
        first
            .approve(&["DB.S.A".into(), "DB.S.B".into()], "t", "r")
            .unwrap();
        set_tolerance(&mut first, "DB.S.A", 60);
        let in_force = first.poll_every(MINUTE).unwrap();
        assert_eq!(in_force, Duration::from_secs(20));
        let replanned = plan_of(&["DB.S.A", "DB.S.B"], 10_000, in_force.as_secs_f64());
        assert_eq!(replanned.cost_model.poll_interval_seconds, 20.0);
        assert_eq!(
            table(&replanned, "DB.S.B")
                .sync
                .as_ref()
                .unwrap()
                .copies_per_day,
            86_400.0 / 20.0
        );
    }

    #[test]
    fn only_approved_tables_are_mirrored_with_the_layout_approved() {
        let mut approved = plan("a0");
        assert!(approved.approved().unwrap().is_empty());
        approved.approve(&["DB.S.A".into()], "t1", "r1").unwrap();
        let a = approved
            .tables
            .iter_mut()
            .find(|t| t.table == "DB.S.A")
            .unwrap();
        let at_approval = a.layout.clone();
        a.layout = PlanLayout::default();
        assert_ne!(at_approval, a.layout);
        let tables = approved.approved().unwrap();
        assert_eq!(tables.keys().collect::<Vec<_>>(), [&t("DB.S.A")]);
        assert_eq!(
            tables[&t("DB.S.A")],
            Layout {
                sort: vec![Ident("ID".into())],
                index: vec![Ident("ID".into())],
            }
        );
    }

    #[test]
    fn a_scoped_plan_says_what_waits_on_the_scope_approval() {
        let mut scoped = plan("a0");
        scoped.scope = Some(Scope::new(&source(), &["DB.S".into()], &[], false, 2.5).unwrap());
        let before = scoped.summary(&[]);
        assert!(before.contains("Scope: DB.S; protected tables not copied; at most USD 2.50/day of sync. Not approved."), "{before}");
        assert!(before.contains("Nothing is copied until the scope is approved: superheavy sync approve --revision <revision>"));

        let selected: Vec<String> = scoped
            .tables
            .iter()
            .filter(|t| t.decision == TableDecision::Selected)
            .map(|t| t.table.clone())
            .collect();
        assert!(!selected.is_empty());
        assert_eq!(scoped.approve_scope("t1", "r1").unwrap(), selected);
        let after = scoped.summary(&[]);
        assert!(after.contains("Approved t1."), "{after}");
        assert!(!after.contains("Nothing is copied"));
        assert_eq!(scoped.approved().unwrap().len(), selected.len());
    }
}
