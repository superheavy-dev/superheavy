use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::time::Duration;

use superheavy_core::{Ident, SourceInstant};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ListedTable {
    pub path: [Ident; 3],
    pub created_on: i64,
    pub dropped: bool,
}

/// A database or schema SHOW DATABASES HISTORY or SHOW SCHEMAS HISTORY lists: live, or dropped
/// and still inside retention, so it can be undropped.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Container {
    pub within: Within,
    pub name: Ident,
    /// Nanoseconds since the Unix epoch.
    pub created_on: i64,
    /// Nanoseconds since the Unix epoch, while dropped.
    pub dropped_on: Option<i64>,
}

/// The longest Time Travel retention Snowflake allows a database or schema, through
/// DATA_RETENTION_TIME_IN_DAYS or MIN_DATA_RETENTION_TIME_IN_DAYS.
const MAX_RETENTION: i64 = 90 * 86_400_000_000_000;

impl Container {
    fn held(&self) -> Held {
        match self.within {
            Within::Account => Held::Database(self.created_on),
            Within::Database(_) | Within::UnlistedDatabase => Held::Schema(self.created_on),
        }
    }
}

/// A database or schema, by its created_on, that may hold a table sharing a checked table's
/// created_on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Held {
    Database(i64),
    Schema(i64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Within {
    /// A database.
    Account,
    /// A schema of the live database with this created_on.
    Database(i64),
    /// A schema whose database the database listing did not list live.
    UnlistedDatabase,
}

pub(crate) struct Census {
    pub at: SourceInstant,
    pub tables: HashMap<[Ident; 3], Checked>,
    /// Every database and schema listed after the tables, or `None` when that listing failed or
    /// was incomplete.
    pub containers: Option<Vec<Container>>,
    /// When this check could not list every database and schema: the instant of the first of
    /// the checks in a row up to it that could not, and why this one could not.
    pub unlisted: Option<(SourceInstant, String)>,
    /// The databases and schemas that may hold a table sharing a checked table's created_on, as
    /// [`follow`] finds them.
    pub held: BTreeSet<Held>,
    /// Counts the checks since a start.
    pub generation: u64,
    /// Tables that may have become other data unseen since a check, until a copy of them stages.
    pub lost: HashMap<[Ident; 3], Lost>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Lost {
    pub since: SourceInstant,
    /// The generation of the check that last found the table lost.
    pub raised: u64,
    /// The `raised` a running copy claimed the loss at, which polls leave out meanwhile.
    pub copying: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Checked {
    pub created_on: i64,
    pub shared: Shared,
    /// Every other table, live or dropped, listed with this created_on.
    pub siblings: Vec<Sibling>,
}

/// Another table a check listed with a table's created_on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Sibling {
    pub path: [Ident; 3],
    pub created_on: i64,
    /// The change token, read for a live sibling only.
    pub token: Option<String>,
    pub dropped: bool,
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
        let siblings = others
            .iter()
            .map(|t| Sibling {
                path: t.path.clone(),
                created_on: t.created_on,
                token: (!t.dropped).then(|| tokens.get(&t.path).cloned()).flatten(),
                dropped: t.dropped,
            })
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
        containers: None,
        unlisted: None,
        held: BTreeSet::new(),
        generation: 0,
        lost: HashMap::new(),
    }
}

/// Carries into `next` the losses no copy has settled, and marks lost since `previous` each
/// table of `next` with a sibling `previous` did not list with the same created_on, change
/// token and drop state, or that `previous` did not check at all. SHOW TABLES HISTORY does not
/// list the tables of a dropped schema or database, so UNDROP can bring back a table that shares
/// a table's created_on and change token, a SWAP can put it in the table's place, and a DROP can
/// hide it again, all between two checks. So when the containers show any undrop since
/// `previous`, or either check could not list them, every table of `next` is lost since
/// `previous`. The first check after a start has no `previous` and marks nothing.
pub(crate) fn follow(previous: Option<Census>, next: &mut Census) {
    next.held = held(previous.as_ref(), next);
    let Some(previous) = previous else {
        return;
    };
    next.generation = previous.generation + 1;
    next.lost = previous.lost;
    let undropped = match (&previous.containers, &next.containers) {
        (Some(before), Some(after)) => undropped(before, after, previous.at, &next.held),
        _ => true,
    };
    for (path, checked) in &next.tables {
        let appeared = undropped
            || previous
                .tables
                .get(path)
                .is_none_or(|before| gained_sibling(before, checked));
        if appeared {
            let lost = next.lost.entry(path.clone()).or_insert(Lost {
                since: previous.at,
                raised: next.generation,
                copying: None,
            });
            lost.since = lost.since.min(previous.at);
            lost.raised = next.generation;
            lost.copying = None;
        }
    }
}

/// Every database and schema `previous` held, and every one `next` lists that may hold a table
/// sharing a checked table's created_on: one a check listed a sibling of a checked table in, by
/// the names either listing gives it, and, when no listing names the schema of such a sibling,
/// every container `next` lists. When the contents of the dropped ones are unknown, so are
/// they: at the first check after a start, after a check that could not list containers, and
/// when a table is checked with a created_on from before `previous` that `previous` did not
/// check it with. When a sibling `previous` listed is gone from `next`, by path and created_on,
/// every container dropped since `previous` may hold it.
fn held(previous: Option<&Census>, next: &Census) -> BTreeSet<Held> {
    let mut held = previous.map(|p| p.held.clone()).unwrap_or_default();
    let Some(after) = next.containers.as_deref() else {
        return held;
    };
    let before = previous
        .and_then(|p| p.containers.as_deref())
        .unwrap_or_default();
    let unseen = previous.is_none_or(|p| {
        p.containers.is_none()
            || next.tables.iter().any(|(path, checked)| {
                checked.created_on <= p.at.0
                    && p.tables
                        .get(path)
                        .is_none_or(|b| b.created_on != checked.created_on)
            })
    });
    if let Some(p) = previous {
        let now: BTreeSet<(&[Ident; 3], i64)> = next
            .tables
            .iter()
            .flat_map(|(path, checked)| {
                std::iter::once((path, checked.created_on))
                    .chain(checked.siblings.iter().map(|s| (&s.path, s.created_on)))
            })
            .collect();
        let vanished = p
            .tables
            .values()
            .flat_map(|checked| &checked.siblings)
            .any(|s| !now.contains(&(&s.path, s.created_on)));
        if vanished {
            held.extend(
                after
                    .iter()
                    .filter(|c| c.dropped_on.is_some_and(|d| d >= p.at.0))
                    .map(Container::held),
            );
        }
    }
    if unseen {
        held.extend(
            after
                .iter()
                .filter(|c| c.dropped_on.is_some())
                .map(Container::held),
        );
    }
    let places: BTreeSet<[&Ident; 2]> = previous
        .into_iter()
        .chain([next])
        .flat_map(|census| census.tables.values())
        .flat_map(|checked| &checked.siblings)
        .map(|sibling| [&sibling.path[0], &sibling.path[1]])
        .collect();
    for [database, schema] in places {
        let mut resolved = false;
        for listing in [before, after] {
            let (found, named) = holding(listing, database, schema);
            resolved |= named;
            held.extend(found);
        }
        if !resolved {
            held.extend(after.iter().map(Container::held));
        }
    }
    held
}

/// Every database `listing` names `database`, and every schema it names `schema` inside one of
/// them or inside a database it does not list live; and whether a schema named `schema` is
/// inside one of those databases.
fn holding(listing: &[Container], database: &Ident, schema: &Ident) -> (Vec<Held>, bool) {
    let databases: Vec<i64> = listing
        .iter()
        .filter(|c| c.within == Within::Account && c.name == *database)
        .map(|c| c.created_on)
        .collect();
    let inside = |c: &&Container| matches!(c.within, Within::Database(d) if databases.contains(&d));
    let schemas: Vec<&Container> = listing
        .iter()
        .filter(|c| c.name == *schema && (inside(c) || c.within == Within::UnlistedDatabase))
        .collect();
    let named = schemas.iter().any(inside);
    let held = databases
        .iter()
        .map(|&d| Held::Database(d))
        .chain(schemas.into_iter().map(Container::held))
        .collect();
    (held, named)
}

/// Whether `after` lists a sibling `before` did not: one at a new path, with another
/// created_on, newly dropped, or newly sharing the table's own created_on and change token. A
/// write to a sibling that does not share the table's token is no new sibling: a twin swapped in
/// and written to afterwards moves the table's own token, which polls see.
fn gained_sibling(before: &Checked, after: &Checked) -> bool {
    let twin = |checked: &Checked, sibling: &Sibling| {
        sibling.created_on == checked.created_on
            && matches!((&checked.shared, &sibling.token),
                (Shared::Yes { token, .. }, Some(other)) if token == other)
    };
    after.siblings.iter().any(|sibling| {
        let earlier: Vec<&Sibling> = before
            .siblings
            .iter()
            .filter(|b| {
                b.path == sibling.path
                    && b.created_on == sibling.created_on
                    && b.dropped == sibling.dropped
            })
            .collect();
        earlier.is_empty() || (twin(after, sibling) && !earlier.iter().any(|b| twin(before, b)))
    })
}

/// Whether `after` shows a container undropped since `before`, a listing taken after
/// `since`: a dropped container with a given drop time is gone, or a live container created by
/// `since` was not live in `before`, as after an UNDROP and a RENAME. A container is told apart
/// by its created_on, and a schema also by its database's; a rename keeps both. A dropped
/// container gone from `after` counts unless `held` leaves it out, or Snowflake's longest
/// retention had passed since its drop by `since`. Neither the retention a listing reports nor a parameter read after the drop
/// bounds the retention it was dropped with: MIN_DATA_RETENTION_TIME_IN_DAYS and a parent's
/// DATA_RETENTION_TIME_IN_DAYS can be lowered after it. A gone schema whose database `after`
/// does not list live counts unless `held` leaves it out, and a container `after` lists again
/// with another drop time, or a schema whose database was not listed live, counts regardless.
pub(crate) fn undropped(
    before: &[Container],
    after: &[Container],
    since: SourceInstant,
    held: &BTreeSet<Held>,
) -> bool {
    type Key = (Within, i64, Option<i64>);
    let key = |c: &Container| (c.within, c.created_on, c.dropped_on);
    let counts = |list: &[Container]| {
        let mut counts: BTreeMap<Key, usize> = BTreeMap::new();
        for container in list {
            *counts.entry(key(container)).or_default() += 1;
        }
        counts
    };
    let (was, now) = (counts(before), counts(after));
    let count = |counts: &BTreeMap<Key, usize>, k: &Key| counts.get(k).copied().unwrap_or_default();
    let parent_live = |c: &Container| match c.within {
        Within::Account => true,
        Within::Database(database) => after.iter().any(|d| {
            d.within == Within::Account && d.dropped_on.is_none() && d.created_on == database
        }),
        Within::UnlistedDatabase => false,
    };
    let relisted = |c: &Container| {
        after.iter().any(|a| {
            a.within == c.within && a.created_on == c.created_on && a.dropped_on != c.dropped_on
        })
    };
    let purged = |c: &Container| {
        let expired = c
            .dropped_on
            .is_some_and(|dropped| dropped.saturating_add(MAX_RETENTION) <= since.0)
            && parent_live(c);
        let unheld = c.within != Within::UnlistedDatabase && !held.contains(&c.held());
        (expired || unheld) && !relisted(c)
    };
    before.iter().any(|c| {
        c.dropped_on.is_some() && count(&now, &key(c)) < count(&was, &key(c)) && !purged(c)
    }) || now.iter().any(|(k, n)| {
        let (_, created_on, dropped_on) = *k;
        dropped_on.is_none() && created_on <= since.0 && count(&was, k) < *n
    })
}

/// Holds `path`'s loss back from polls while a copy that starts now runs, and returns it.
pub(crate) fn claim(census: &mut Census, path: &[Ident; 3]) -> Option<Lost> {
    census.lost.get_mut(path).map(|lost| {
        lost.copying = Some(lost.raised);
        *lost
    })
}

/// Ends the copy that claimed `path`'s loss. A copy that committed opened after the check that
/// raised the loss, so the loss is dropped; otherwise polls report it again. A loss a later check
/// raised again stays.
pub(crate) fn settle(census: &mut Census, path: &[Ident; 3], committed: bool) {
    match census.lost.get_mut(path) {
        Some(lost) if committed && lost.copying == Some(lost.raised) => {
            census.lost.remove(path);
        }
        Some(lost) => lost.copying = None,
        None => {}
    }
}

/// The instant since which `path` may hold other data, for a poll to report.
pub(crate) fn lost_since(census: &Census, path: &[Ident; 3]) -> Option<SourceInstant> {
    census
        .lost
        .get(path)
        .filter(|lost| lost.copying.is_none())
        .map(|lost| lost.since)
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
        first.containers = Some(Vec::new());
        follow(None, &mut first);
        assert!(
            first.lost.is_empty(),
            "the first check has nothing to compare"
        );

        let mut after = before.to_vec();
        after.push(listed("OTHER", "B", 1, false));
        after.retain(|t| t.path != path("S", "M"));
        let mut second = census(SourceInstant(20), &checked, &after, &tokens);
        second.containers = Some(Vec::new());
        follow(Some(first), &mut second);
        let lost = |census: &Census| {
            let mut lost: Vec<_> = census
                .lost
                .keys()
                .map(|p| (p.clone(), lost_since(census, p)))
                .collect();
            lost.sort();
            lost
        };
        assert_eq!(
            lost(&second),
            [
                (path("S", "A"), Some(SourceInstant(10))),
                (path("S", "N"), Some(SourceInstant(10))),
            ],
            "A gained a sibling and N was not checked before; K kept its siblings"
        );

        let mut third = census(SourceInstant(30), &checked, &after, &tokens);
        third.containers = Some(Vec::new());
        follow(Some(second), &mut third);
        assert_eq!(lost(&third).len(), 2, "unsettled losses carry over");
    }

    #[test]
    fn a_sibling_at_a_listed_path_with_another_token_counts_as_appeared() {
        let checked = [path("S", "A")];
        let listed = [listed("S", "A", 1, false), listed("S", "B", 1, false)];
        let tokens = |b: &str| -> HashMap<[Ident; 3], String> {
            [("A", "7"), ("B", b)]
                .into_iter()
                .map(|(name, token)| (path("S", name), token.to_string()))
                .collect()
        };
        let mut first = census(SourceInstant(10), &checked, &listed, &tokens("5"));
        first.containers = Some(Vec::new());
        let mut second = census(SourceInstant(20), &checked, &listed, &tokens("7"));
        second.containers = Some(Vec::new());
        follow(None, &mut first);
        follow(Some(first), &mut second);
        assert_eq!(
            lost_since(&second, &path("S", "A")),
            Some(SourceInstant(10))
        );
    }

    #[test]
    fn a_committed_copy_settles_a_loss_unless_a_later_check_raised_it_again() {
        let checked = [path("S", "A")];
        let listed = [listed("S", "A", 1, false)];
        let a = path("S", "A");
        let check = |at: i64, previous: Option<Census>| {
            let mut next = census(SourceInstant(at), &checked, &listed, &HashMap::new());
            next.containers = previous.is_none().then(Vec::new);
            follow(previous, &mut next);
            next
        };
        let mut second = check(20, Some(check(10, None)));
        claim(&mut second, &a).unwrap();
        assert_eq!(
            lost_since(&second, &a),
            None,
            "held back while the copy runs"
        );
        settle(&mut second, &a, false);
        assert_eq!(
            lost_since(&second, &a),
            Some(SourceInstant(10)),
            "a failed copy"
        );

        claim(&mut second, &a).unwrap();
        let mut third = check(30, Some(second));
        settle(&mut third, &a, true);
        assert_eq!(
            lost_since(&third, &a),
            Some(SourceInstant(10)),
            "raised again during the copy"
        );
        claim(&mut third, &a).unwrap();
        settle(&mut third, &a, true);
        assert_eq!(lost_since(&third, &a), None);
    }

    const DAY: i64 = 86_400_000_000_000;

    fn container(within: Within, created_on: i64, dropped_on: Option<i64>) -> Container {
        named(&format!("C{created_on}"), within, created_on, dropped_on)
    }

    fn named(name: &str, within: Within, created_on: i64, dropped_on: Option<i64>) -> Container {
        Container {
            within,
            name: Ident(name.into()),
            created_on,
            dropped_on,
        }
    }

    fn every(listing: &[Container]) -> BTreeSet<Held> {
        listing.iter().map(Container::held).collect()
    }

    fn database(created_on: i64) -> Container {
        container(Within::Account, created_on, None)
    }

    /// A schema of database 1, dropped at `dropped_on`, is gone from the second listing taken
    /// after `since`.
    fn gone_schema_is_undropped(within: Within, dropped_on: i64, since: i64) -> bool {
        let before = [database(1), container(within, 5, Some(dropped_on))];
        undropped(
            &before,
            &[database(1)],
            SourceInstant(since),
            &every(&before),
        )
    }

    #[test]
    fn a_gone_container_is_purged_only_once_ninety_days_have_passed_since_its_drop() {
        let dropped = 10 * DAY;
        assert!(!gone_schema_is_undropped(
            Within::Database(1),
            dropped,
            dropped + 90 * DAY
        ));
        assert!(gone_schema_is_undropped(
            Within::Database(1),
            dropped,
            dropped + 90 * DAY - 1
        ));
        let gone_database = |since| {
            let before = [container(Within::Account, 3, Some(dropped))];
            undropped(&before, &[], SourceInstant(since), &every(&before))
        };
        assert!(!gone_database(dropped + 90 * DAY));
        assert!(gone_database(dropped + 90 * DAY - 1));
    }

    #[test]
    fn a_gone_schema_whose_database_is_not_listed_live_is_never_purged() {
        let long_after = 1_000 * DAY;
        assert!(gone_schema_is_undropped(
            Within::Database(2),
            DAY,
            long_after
        ));
        assert!(gone_schema_is_undropped(
            Within::UnlistedDatabase,
            DAY,
            long_after
        ));
    }

    #[test]
    fn a_container_listed_again_with_another_drop_time_is_never_purged() {
        let long_after = 1_000 * DAY;
        let before = [database(1), container(Within::Database(1), 5, Some(DAY))];
        let after = [
            database(1),
            container(Within::Database(1), 5, Some(long_after - 1)),
        ];
        assert!(undropped(
            &before,
            &after,
            SourceInstant(long_after),
            &every(&before)
        ));
        assert!(
            undropped(&before, &after, SourceInstant(DAY + 1), &BTreeSet::new()),
            "a container that held no sibling"
        );
    }

    /// Database D (100) holds schema S (101) with the checked table D.S.A (created_on 1).
    fn home() -> Vec<Container> {
        vec![
            named("D", Within::Account, 100, None),
            named("S", Within::Database(100), 101, None),
        ]
    }

    fn listed_in(database: &str, schema: &str, name: &str, created_on: i64) -> ListedTable {
        ListedTable {
            path: [database, schema, name].map(|p| Ident(p.into())),
            created_on,
            dropped: false,
        }
    }

    /// The check at `at` of D.S.A, created at `a_created`, after `previous`, listing A and
    /// `others` as tables and `containers` as databases and schemas.
    fn check_at(
        at: i64,
        a_created: i64,
        others: &[ListedTable],
        containers: Option<Vec<Container>>,
        previous: Option<Census>,
    ) -> Census {
        let mut listed = vec![listed_in("D", "S", "A", a_created)];
        listed.extend_from_slice(others);
        let tokens = listed
            .iter()
            .map(|t| (t.path.clone(), "7".into()))
            .collect();
        let mut next = census(SourceInstant(at), &[path("S", "A")], &listed, &tokens);
        next.containers = containers;
        follow(previous, &mut next);
        next
    }

    /// The checks at 10, 20 and 30 of D.S.A, listing `others` as tables at 10 and the
    /// containers of `home` and then each of `listings`; when A is lost, since when.
    fn lost_through(others: &[ListedTable], listings: [&[Container]; 3]) -> Option<SourceInstant> {
        let with = |extra: &[Container]| Some([home(), extra.to_vec()].concat());
        let first = check_at(10, 1, others, with(listings[0]), None);
        let second = check_at(20, 1, &[], with(listings[1]), Some(first));
        let third = check_at(30, 1, &[], with(listings[2]), Some(second));
        lost_since(&third, &path("S", "A"))
    }

    #[test]
    fn an_empty_schema_dropped_after_the_first_check_is_no_undrop_when_gone() {
        let ci = |dropped_on| [named("CI", Within::Database(100), 12, dropped_on)];
        assert_eq!(
            lost_through(&[], [&ci(None), &ci(Some(15)), &[]]),
            None,
            "listed live, then dropped, then gone"
        );
        assert_eq!(
            lost_through(&[], [&[], &ci(Some(15)), &[]]),
            None,
            "first listed dropped, then gone"
        );
        let ci_database = |dropped_on| [named("CI_DB", Within::Account, 12, dropped_on)];
        assert_eq!(
            lost_through(&[], [&ci_database(None), &ci_database(Some(15)), &[]]),
            None,
            "a database"
        );
        let x = |dropped_on| named("X", Within::Database(12), 13, dropped_on);
        let ci_live = named("CI_DB", Within::Account, 12, None);
        assert_eq!(
            lost_through(
                &[],
                [
                    &[ci_live.clone(), x(None)],
                    &[ci_live, x(Some(15))],
                    &[named("CI_DB", Within::Account, 12, Some(25))],
                ]
            ),
            None,
            "a dropped schema gone with its database"
        );
    }

    #[test]
    fn a_container_a_check_listed_a_sibling_in_is_an_undrop_when_gone() {
        let twin = [listed_in("D", "CI", "B", 1)];
        let ci = |dropped_on| [named("CI", Within::Database(100), 12, dropped_on)];
        assert_eq!(
            lost_through(&twin, [&ci(None), &ci(Some(15)), &[]]),
            Some(SourceInstant(20))
        );
        let twin = [listed_in("CI_DB", "X", "B", 1)];
        let ci_database = [
            named("CI_DB", Within::Account, 12, None),
            named("X", Within::Database(12), 13, None),
        ];
        assert_eq!(
            lost_through(
                &twin,
                [
                    &ci_database,
                    &[named("CI_DB", Within::Account, 12, Some(15))],
                    &[],
                ]
            ),
            Some(SourceInstant(20)),
            "the database of the schema the sibling was in"
        );
    }

    #[test]
    fn a_container_dropped_before_the_first_check_is_an_undrop_when_gone() {
        let old = [named("OLD", Within::Database(100), 12, Some(5))];
        assert_eq!(
            lost_through(&[], [&old, &old, &[]]),
            Some(SourceInstant(20))
        );
        let old = [named("OLD_DB", Within::Account, 12, Some(5))];
        assert_eq!(
            lost_through(&[], [&old, &old, &[]]),
            Some(SourceInstant(20))
        );
    }

    #[test]
    fn a_container_whose_contents_a_check_could_not_see_is_held() {
        let ci = named("CI", Within::Database(100), 12, Some(15));
        let held = |previous: Census, a_created: i64| {
            let next = check_at(
                30,
                a_created,
                &[],
                Some([home(), vec![ci.clone()]].concat()),
                Some(previous),
            );
            next.held.contains(&Held::Schema(12))
        };
        let first = || check_at(10, 1, &[], Some(home()), None);
        let unlisted = check_at(20, 1, &[], None, Some(first()));
        assert!(held(unlisted, 1), "after a check that listed no containers");
        assert!(held(first(), 5), "A checked with an older created_on");
        let mut unchecked = first();
        unchecked.tables.clear();
        assert!(held(unchecked, 1), "A not checked before");
        assert!(
            !held(first(), 25),
            "A replaced by a table created after the check before"
        );
        assert!(!held(first(), 1), "nothing changed");
    }

    #[test]
    fn a_sibling_in_a_schema_no_listing_names_holds_every_container() {
        let twin = [listed_in("D", "GONE", "B", 1)];
        let ci = named("CI", Within::Database(100), 12, None);
        let first = check_at(10, 1, &twin, Some([home(), vec![ci]].concat()), None);
        assert!(first.held.contains(&Held::Schema(12)));
        assert!(first.held.contains(&Held::Schema(101)));
    }

    #[test]
    fn a_gone_schema_whose_database_was_not_listed_live_counts_even_unheld() {
        let before = [
            database(1),
            container(Within::UnlistedDatabase, 5, Some(DAY)),
        ];
        assert!(undropped(
            &before,
            &[database(1)],
            SourceInstant(DAY + 1),
            &BTreeSet::new()
        ));
        let before = [database(1), container(Within::Database(2), 5, Some(DAY))];
        assert!(
            !undropped(
                &before,
                &[database(1)],
                SourceInstant(DAY + 1),
                &BTreeSet::new()
            ),
            "a database that was listed, and dropped since"
        );
    }

    #[test]
    fn a_same_named_schema_of_an_unlisted_database_does_not_resolve_a_sibling() {
        let twin = [listed_in("D2", "X", "B", 1)];
        let containers = [
            home(),
            vec![
                named("X", Within::UnlistedDatabase, 12, None),
                named("CI", Within::Database(100), 13, None),
            ],
        ]
        .concat();
        let first = check_at(10, 1, &twin, Some(containers), None);
        assert!(first.held.contains(&Held::Schema(12)));
        assert!(
            first.held.contains(&Held::Schema(13)),
            "no listed D2 holds X, so every container is held"
        );
        assert!(first.held.contains(&Held::Database(100)));
    }

    #[test]
    fn a_sibling_is_held_under_the_name_either_listing_gives_its_schema() {
        let before = [
            named("T", Within::Database(100), 12, None),
            named("E", Within::Database(100), 13, None),
        ];
        let after = [
            named("T2", Within::Database(100), 12, None),
            named("T", Within::Database(100), 13, None),
        ];
        let first = check_at(10, 1, &[], Some([home(), before.to_vec()].concat()), None);
        let twin = [listed_in("D", "T", "B", 1)];
        let second = check_at(
            20,
            1,
            &twin,
            Some([home(), after.to_vec()].concat()),
            Some(first),
        );
        assert!(second.held.contains(&Held::Schema(12)), "renamed away");
        assert!(second.held.contains(&Held::Schema(13)), "renamed onto");
        assert!(second.held.contains(&Held::Database(100)));
        assert!(!second.held.contains(&Held::Schema(101)));
    }

    #[test]
    fn a_cycle_runs_from_the_check_for_one_interval() {
        let census = Census {
            at: SourceInstant(1_000),
            tables: HashMap::new(),
            containers: None,
            unlisted: None,
            held: BTreeSet::new(),
            generation: 0,
            lost: HashMap::new(),
        };
        let every = Duration::from_nanos(10);
        assert!(!in_cycle(&census, every, SourceInstant(999)));
        assert!(in_cycle(&census, every, SourceInstant(1_000)));
        assert!(in_cycle(&census, every, SourceInstant(1_010)));
        assert!(!in_cycle(&census, every, SourceInstant(1_011)));
    }

    #[test]
    fn a_sibling_moved_into_a_schema_dropped_before_the_next_check_holds_that_schema() {
        let twin = [listed_in("D", "T", "B", 1)];
        let t = named("T", Within::Database(100), 11, None);
        let m = |dropped_on| named("M", Within::Database(100), 12, dropped_on);
        assert_eq!(
            lost_through(
                &twin,
                [&[t.clone(), m(None)], &[t.clone(), m(Some(15))], &[t]]
            ),
            Some(SourceInstant(20)),
            "B listed in T at 10, moved into M and M dropped before 20, M gone at 30"
        );
    }

    #[test]
    fn a_sibling_listed_between_two_schema_swaps_holds_the_schema_dropped_after() {
        let x11 = named("X", Within::Database(100), 11, None);
        let y12 = named("Y", Within::Database(100), 12, None);
        let with = |extra: Vec<Container>| Some([home(), extra].concat());
        let first = check_at(10, 1, &[], with(vec![x11.clone(), y12.clone()]), None);
        let second = check_at(
            20,
            1,
            &[listed_in("D", "X", "B", 1)],
            with(vec![x11.clone(), y12]),
            Some(first),
        );
        let mut third = check_at(
            30,
            1,
            &[],
            with(vec![
                x11.clone(),
                named("Y", Within::Database(100), 12, Some(25)),
            ]),
            Some(second),
        );
        let a = path("S", "A");
        claim(&mut third, &a);
        settle(&mut third, &a, true);
        assert_eq!(lost_since(&third, &a), None, "a copy after 30 committed");
        let fourth = check_at(40, 1, &[], with(vec![x11]), Some(third));
        assert_eq!(
            lost_since(&fourth, &a),
            Some(SourceInstant(30)),
            "schema 12 was named X at the table listing of 20 and Y in every container listing"
        );
    }

    #[test]
    fn ci_churn_without_clones_holds_nothing_and_raises_no_loss() {
        let with = |extra: Vec<Container>| Some([home(), extra].concat());
        let mut previous = Some(check_at(10, 1, &[], with(vec![]), None));
        let mut live: Vec<Container> = Vec::new();
        for i in 0..200i64 {
            let at = 20 + 10 * i;
            let mut listing = vec![named(
                &format!("CI_{i}"),
                Within::Database(100),
                1_000 + i,
                Some(at - 2),
            )];
            listing.append(&mut live);
            let ci_database = format!("CIDB_{i}");
            listing.push(named(&ci_database, Within::Account, 5_000 + i, None));
            listing.push(named(
                "PUBLIC",
                Within::Database(5_000 + i),
                6_000 + i,
                None,
            ));
            live.push(named(
                &ci_database,
                Within::Account,
                5_000 + i,
                Some(at + 3),
            ));
            let next = check_at(at, 1, &[], with(listing), previous.take());
            assert_eq!(lost_since(&next, &path("S", "A")), None, "check {i}");
            assert!(next.held.is_empty(), "check {i}: {:?}", next.held);
            previous = Some(next);
        }
    }

    #[test]
    fn a_ci_clone_of_the_checked_schema_is_an_undrop_when_gone() {
        let twin = [listed_in("D", "CI", "A", 1)];
        let ci = |dropped_on| [named("CI", Within::Database(100), 12, dropped_on)];
        assert_eq!(
            lost_through(&twin, [&ci(None), &ci(Some(15)), &[]]),
            Some(SourceInstant(20))
        );
    }
}
