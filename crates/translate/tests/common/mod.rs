#![allow(
    dead_code,
    reason = "each test binary uses a different part of the fixture"
)]

use superheavy_core::{Ident, SourceId, TableRef};
use superheavy_translate::{
    ColumnDef, ColumnRef, Lookup, MemoryCatalog, Session, TableDef, Translation, ViewDef, translate,
};

pub fn table_ref(path: [&str; 3]) -> TableRef {
    TableRef {
        source: SourceId("acct".into()),
        path: path.iter().map(|p| Ident((*p).into())).collect(),
    }
}

pub fn column(path: [&str; 3], column: &str) -> ColumnRef {
    ColumnRef {
        table: table_ref(path),
        column: Ident(column.into()),
    }
}

pub fn col(name: &str, source_type: &str) -> ColumnDef {
    ColumnDef {
        name: Ident(name.into()),
        source_type: source_type.into(),
        collation: None,
        protected: false,
    }
}

pub fn protected(name: &str, source_type: &str) -> ColumnDef {
    ColumnDef {
        protected: true,
        ..col(name, source_type)
    }
}

pub fn add_table(catalog: &mut MemoryCatalog, path: [&str; 3], columns: Vec<ColumnDef>) {
    catalog.insert(
        path,
        Lookup::Table(TableDef {
            table: table_ref(path),
            engine_relation: format!("{}_{}_{}", path[0], path[1], path[2]).to_lowercase(),
            columns,
        }),
    );
}

pub fn add_view(catalog: &mut MemoryCatalog, path: [&str; 3], query: &str, secure: bool) {
    catalog.insert(
        path,
        Lookup::View(ViewDef {
            table: table_ref(path),
            query: query.into(),
            columns: None,
            secure,
        }),
    );
}

pub const CUSTOMERS: [&str; 3] = ["SALES", "PUBLIC", "CUSTOMERS"];
pub const ORDERS: [&str; 3] = ["SALES", "PUBLIC", "ORDERS"];

/// A retail schema where CUSTOMERS.EMAIL carries a masking policy, and V_CUST filters on it
/// without projecting it.
pub fn retail() -> MemoryCatalog {
    let mut catalog = MemoryCatalog::default();
    add_table(
        &mut catalog,
        CUSTOMERS,
        vec![
            col("ID", "NUMBER(38,0)"),
            protected("EMAIL", "VARCHAR(256)"),
            col("NAME", "VARCHAR"),
            col("REGION", "VARCHAR"),
        ],
    );
    add_table(
        &mut catalog,
        ORDERS,
        vec![
            col("ID", "NUMBER(38,0)"),
            col("CUSTOMER_ID", "NUMBER(38,0)"),
            col("AMOUNT", "NUMBER(10,2)"),
            col("ORDERED_ON", "DATE"),
        ],
    );
    add_view(
        &mut catalog,
        ["SALES", "PUBLIC", "V_CUST"],
        "select o.id, o.amount from orders o join customers c on o.customer_id = c.id where c.email like '%@example.com'",
        false,
    );
    add_view(
        &mut catalog,
        ["SALES", "PUBLIC", "V_ORDERS"],
        "select id, customer_id, amount from orders",
        false,
    );
    add_view(
        &mut catalog,
        ["SALES", "PUBLIC", "V_SECURE"],
        "select id from customers",
        true,
    );
    catalog
}

pub fn session() -> Session {
    Session::new(Some(Ident("SALES".into())), Some(Ident("PUBLIC".into())))
}

pub fn run(sql: &str) -> Translation {
    translate(sql, &session(), &retail())
}
