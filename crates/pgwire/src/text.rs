use std::ops::Range;

use sqlparser::tokenizer::{Location, Span};
use superheavy_core::TableRef;

pub(crate) fn display(table: &TableRef) -> String {
    table
        .path
        .iter()
        .map(|p| p.0.as_str())
        .collect::<Vec<_>>()
        .join(".")
}

/// The byte range of `sql` a parser span covers. sqlparser counts lines and columns from 1, in
/// characters.
pub(crate) fn range(sql: &str, span: Span) -> Option<Range<usize>> {
    let start = offset(sql, span.start)?;
    let end = offset(sql, span.end)?;
    (start < end).then_some(start..end)
}

fn offset(sql: &str, at: Location) -> Option<usize> {
    let line = usize::try_from(at.line).ok()?.checked_sub(1)?;
    let column = usize::try_from(at.column).ok()?.checked_sub(1)?;
    let mut lines = 0;
    let mut start = 0;
    for (i, c) in sql.char_indices() {
        if lines == line {
            break;
        }
        if c == '\n' {
            lines += 1;
            start = i + 1;
        }
    }
    if lines != line {
        return None;
    }
    let rest = &sql[start..];
    match rest.char_indices().nth(column) {
        Some((i, _)) => Some(start + i),
        None if rest.chars().count() == column => Some(sql.len()),
        None => None,
    }
}
