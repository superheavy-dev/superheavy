use std::collections::HashMap;
use std::time::Duration;

use superheavy_core::{Ident, SourceInstant};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ListedTable {
    pub path: [Ident; 3],
    pub created_on: i64,
    pub dropped: bool,
}

pub(crate) struct Census {
    pub at: SourceInstant,
    pub tables: HashMap<[Ident; 3], Checked>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Checked {
    pub created_on: i64,
    pub shared: Shared,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Shared {
    No,
    Yes { token: String, collides: bool },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Standing {
    Clean,
    Collides,
    Unchecked,
}

pub(crate) fn tokens_to_read(checked: &[[Ident; 3]], listed: &[ListedTable]) -> Vec<[Ident; 3]> {
    let mut wanted: Vec<[Ident; 3]> = Vec::new();
    for path in checked {
        let Some(created_on) = live_created_on(listed, path) else {
            continue;
        };
        let group: Vec<&ListedTable> = listed
            .iter()
            .filter(|t| t.created_on == created_on)
            .collect();
        if group.len() < 2 {
            continue;
        }
        for table in group.into_iter().filter(|t| !t.dropped) {
            if !wanted.contains(&table.path) {
                wanted.push(table.path.clone());
            }
        }
    }
    wanted
}

pub(crate) fn census(
    at: SourceInstant,
    checked: &[[Ident; 3]],
    listed: &[ListedTable],
    tokens: &HashMap<[Ident; 3], String>,
) -> Census {
    let mut tables = HashMap::new();
    for path in checked {
        let Some(created_on) = live_created_on(listed, path) else {
            continue;
        };
        let others: Vec<&ListedTable> = listed
            .iter()
            .filter(|t| t.created_on == created_on && !(t.path == *path && !t.dropped))
            .collect();
        let shared = if others.is_empty() {
            Shared::No
        } else {
            let token = tokens[path].clone();
            let collides = others
                .iter()
                .any(|t| t.dropped || tokens.get(&t.path) == Some(&token));
            Shared::Yes { token, collides }
        };
        tables.insert(path.clone(), Checked { created_on, shared });
    }
    Census { at, tables }
}

fn live_created_on(listed: &[ListedTable], path: &[Ident; 3]) -> Option<i64> {
    listed
        .iter()
        .find(|t| t.path == *path && !t.dropped)
        .map(|t| t.created_on)
}

pub(crate) fn standing(
    census: &Census,
    path: &[Ident; 3],
    created_on: i64,
    token: &str,
) -> Standing {
    match census.tables.get(path) {
        Some(checked) if checked.created_on == created_on => match &checked.shared {
            Shared::No => Standing::Clean,
            Shared::Yes { token: seen, .. } if seen != token => Standing::Unchecked,
            Shared::Yes { collides: true, .. } => Standing::Collides,
            Shared::Yes {
                collides: false, ..
            } => Standing::Clean,
        },
        _ => Standing::Unchecked,
    }
}

pub(crate) fn shares_created_on(census: &Census, path: &[Ident; 3]) -> bool {
    matches!(
        census.tables.get(path),
        Some(Checked {
            shared: Shared::Yes { .. },
            ..
        })
    )
}

pub(crate) fn in_cycle(census: &Census, every: Duration, at: SourceInstant) -> bool {
    let every = i64::try_from(every.as_nanos()).unwrap_or(i64::MAX);
    census.at <= at && at.0 <= census.at.0.saturating_add(every)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(schema: &str, name: &str) -> [Ident; 3] {
        ["D", schema, name].map(|p| Ident(p.into()))
    }

    fn listed(schema: &str, name: &str, created_on: i64, dropped: bool) -> ListedTable {
        ListedTable {
            path: path(schema, name),
            created_on,
            dropped,
        }
    }

    #[test]
    fn judges_each_table_by_the_tables_created_at_the_same_instant() {
        let listed = [
            listed("S", "ALONE", 1, false),
            listed("S", "A", 2, false),
            listed("S", "B", 2, false),
            listed("S", "C", 3, false),
            listed("S", "D", 3, false),
            listed("S", "E", 4, false),
            listed("S", "E", 4, true),
            listed("S", "OLD", 5, true),
        ];
        let checked = [
            path("S", "ALONE"),
            path("S", "A"),
            path("S", "C"),
            path("S", "E"),
        ];
        assert_eq!(
            tokens_to_read(&checked, &listed),
            [
                path("S", "A"),
                path("S", "B"),
                path("S", "C"),
                path("S", "D"),
                path("S", "E")
            ]
        );
        let tokens: HashMap<[Ident; 3], String> =
            [("A", "7"), ("B", "7"), ("C", "7"), ("D", "8"), ("E", "9")]
                .into_iter()
                .map(|(name, token)| (path("S", name), token.to_string()))
                .collect();
        let census = census(SourceInstant(0), &checked, &listed, &tokens);
        let judge = |name: &str, created_on: i64, token: &str| {
            standing(&census, &path("S", name), created_on, token)
        };
        assert_eq!(judge("ALONE", 1, "anything"), Standing::Clean);
        assert_eq!(judge("ALONE", 6, "anything"), Standing::Unchecked);
        assert_eq!(judge("A", 2, "7"), Standing::Collides);
        assert_eq!(judge("C", 3, "7"), Standing::Clean);
        assert_eq!(judge("C", 3, "10"), Standing::Unchecked);
        assert_eq!(judge("E", 4, "9"), Standing::Collides, "a dropped sibling");
        assert_eq!(judge("B", 2, "7"), Standing::Unchecked, "not checked");
    }

    #[test]
    fn a_cycle_runs_from_the_check_for_one_interval() {
        let census = Census {
            at: SourceInstant(1_000),
            tables: HashMap::new(),
        };
        let every = Duration::from_nanos(10);
        assert!(!in_cycle(&census, every, SourceInstant(999)));
        assert!(in_cycle(&census, every, SourceInstant(1_000)));
        assert!(in_cycle(&census, every, SourceInstant(1_010)));
        assert!(!in_cycle(&census, every, SourceInstant(1_011)));
    }
}
