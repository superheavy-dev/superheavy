use superheavy_core::{Ident, SourceId, TableRef};
use superheavy_snowflake::{BaseColumns, predicate_columns};

#[test]
fn qualified_predicate_is_not_rebound_to_same_named_inner_table() {
    let table = |db: &str| TableRef {
        source: SourceId("synthetic".to_string()),
        path: [db, "S", "T"].map(|name| Ident(name.to_string())).to_vec(),
    };
    let inner = table("INNER_DB");
    let logged = BaseColumns::from([
        (table("OUTER_DB"), ["ID".to_string()].into()),
        (inner.clone(), ["ID".to_string()].into()),
    ]);
    let predicates = predicate_columns(
        "SELECT OUTER_DB.S.T.ID FROM OUTER_DB.S.T WHERE EXISTS (SELECT 1 FROM INNER_DB.S.T WHERE OUTER_DB.S.T.ID = 7 AND INNER_DB.S.T.ID > 3)",
        &logged,
    );
    assert!(
        !predicates
            .iter()
            .any(|p| p.table == inner && p.point_lookup),
        "the inner table has a range, not a point lookup: {predicates:?}"
    );
}
