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
    /// Tables a check found with a sibling the check before it did not list, each with that
    /// earlier check's instant, until a poll reports them.
    pub lost: HashMap<[Ident; 3], SourceInstant>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Checked {
    pub created_on: i64,
    pub shared: Shared,
    /// Every other table, live or dropped, listed with this created_on.
    pub siblings: Vec<[Ident; 3]>,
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
        let siblings = others.iter().map(|t| t.path.clone()).collect();
        let shared = if others.is_empty() {
            Shared::No
        } else {
            let token = tokens[path].clone();
            let collides = others
                .iter()
                .any(|t| t.dropped || tokens.get(&t.path) == Some(&token));
            Shared::Yes { token, collides }
        };
        tables.insert(
            path.clone(),
            Checked {
                created_on,
                shared,
                siblings,
            },
        );
    }
    Census {
        at,
        tables,
        lost: HashMap::new(),
    }
}

/// Carries into `next` the losses `previous` has not reported, and marks lost since
/// `previous` each table of `next` with a sibling `previous` did not list, or that
/// `previous` did not check at all. A table can become such a sibling unseen, through UNDROP
/// SCHEMA or UNDROP DATABASE, and be swapped in before any check lists it. The first check
/// after a start has no `previous` and needs none, as every table is copied again then.
pub(crate) fn follow(previous: Option<Census>, next: &mut Census) {
    let Some(previous) = previous else {
        return;
    };
    next.lost = previous.lost;
    for (path, checked) in &next.tables {
        let appeared = previous.tables.get(path).is_none_or(|before| {
            checked
                .siblings
                .iter()
                .any(|s| !before.siblings.contains(s))
        });
        if appeared {
            let since = next.lost.entry(path.clone()).or_insert(previous.at);
            *since = (*since).min(previous.at);
        }
    }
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
    fn a_check_marks_lost_each_table_with_a_sibling_or_a_check_the_one_before_lacked() {
        let tokens: HashMap<[Ident; 3], String> = [("A", "7"), ("N", "7")]
            .into_iter()
            .map(|(name, token)| (path("S", name), token.to_string()))
            .collect();
        let checked = [path("S", "A"), path("S", "K"), path("S", "N")];
        let before = [
            listed("S", "A", 1, false),
            listed("S", "K", 2, false),
            listed("S", "N", 3, false),
            listed("S", "M", 3, true),
        ];
        let mut first = census(SourceInstant(10), &checked[..2], &before, &tokens);
        follow(None, &mut first);
        assert!(
            first.lost.is_empty(),
            "the first check has nothing to compare"
        );

        let mut after = before.to_vec();
        after.push(listed("OTHER", "B", 1, false));
        after.retain(|t| t.path != path("S", "M"));
        let mut second = census(SourceInstant(20), &checked, &after, &tokens);
        follow(Some(first), &mut second);
        assert_eq!(
            second.lost,
            HashMap::from([
                (path("S", "A"), SourceInstant(10)),
                (path("S", "N"), SourceInstant(10)),
            ]),
            "A gained a sibling and N was not checked before; K kept its siblings"
        );

        let mut third = census(SourceInstant(30), &checked, &after, &tokens);
        follow(Some(second), &mut third);
        assert_eq!(third.lost.len(), 2, "unreported losses carry over");
    }

    #[test]
    fn a_cycle_runs_from_the_check_for_one_interval() {
        let census = Census {
            at: SourceInstant(1_000),
            tables: HashMap::new(),
            lost: HashMap::new(),
        };
        let every = Duration::from_nanos(10);
        assert!(!in_cycle(&census, every, SourceInstant(999)));
        assert!(in_cycle(&census, every, SourceInstant(1_000)));
        assert!(in_cycle(&census, every, SourceInstant(1_010)));
        assert!(!in_cycle(&census, every, SourceInstant(1_011)));
    }
}
