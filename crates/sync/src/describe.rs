use superheavy_core::Ineligible;
use superheavy_core::selection::{Block, Policy};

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
