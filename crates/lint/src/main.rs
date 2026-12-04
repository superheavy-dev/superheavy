use std::fmt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use proc_macro2::{LineColumn, TokenStream, TokenTree};

const EXTERNAL_CAUSES: &[&str] = &["Snowflake", "DuckDB", "Iceberg", "Parquet", "Arrow", "S3"];

fn main() -> ExitCode {
    let root = std::env::args_os()
        .nth(1)
        .map_or_else(|| PathBuf::from("."), PathBuf::from);
    match check(&root) {
        Ok(violations) if violations.is_empty() => ExitCode::SUCCESS,
        Ok(violations) => {
            for violation in &violations {
                eprintln!("{violation}");
            }
            eprintln!("\n{} comment(s) break the comment rule.", violations.len());
            ExitCode::FAILURE
        }
        Err(error) => {
            eprintln!("{error}");
            ExitCode::from(2)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Line,
    Doc,
    Block,
}

#[derive(Debug)]
struct Comment {
    line: usize,
    kind: Kind,
    text: String,
    own_line: bool,
}

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Violation {
    path: PathBuf,
    line: usize,
    kind: Kind,
    text: String,
}

impl fmt::Display for Violation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let fix = match self.kind {
            Kind::Block => {
                "block comments are not allowed. Delete it, or use one of the line comment forms."
                    .to_string()
            }
            Kind::Line | Kind::Doc => format!(
                "this line comment names no external cause. Delete it, or, when it explains behaviour forced by something we cannot change, start it with \"// <cause>: \" where <cause> is one of {} (add a new external system to EXTERNAL_CAUSES in crates/lint/src/main.rs), or link the issue that records the constraint with an https:// URL.",
                EXTERNAL_CAUSES.join(", ")
            ),
        };
        write!(
            f,
            "{}:{}: {}\n    {}",
            self.path.display(),
            self.line,
            self.text.trim(),
            fix
        )
    }
}

fn check(root: &Path) -> Result<Vec<Violation>, String> {
    let mut files = Vec::new();
    rust_files(root, &mut files)?;
    let mut violations = Vec::new();
    for path in files {
        let source =
            std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        let relative = path.strip_prefix(root).unwrap_or(&path).to_path_buf();
        for (line, kind, text) in
            judge(&source).map_err(|e| format!("{}: {e}", relative.display()))?
        {
            violations.push(Violation {
                path: relative.clone(),
                line,
                kind,
                text,
            });
        }
    }
    violations.sort();
    Ok(violations)
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
    let mut entries = std::fs::read_dir(dir)
        .map_err(|e| format!("{}: {e}", dir.display()))?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("{}: {e}", dir.display()))?;
    entries.sort();
    for path in entries {
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if name.starts_with('.') || name == "target" {
            continue;
        }
        if path.is_dir() {
            rust_files(&path, out)?;
        } else if name.ends_with(".rs") {
            out.push(path);
        }
    }
    Ok(())
}

fn judge(source: &str) -> Result<Vec<(usize, Kind, String)>, String> {
    let mut out = Vec::new();
    let mut cause_line = None;
    for comment in comments(source)? {
        let fine = match comment.kind {
            Kind::Doc => true,
            Kind::Block => false,
            Kind::Line => {
                let continues = comment.own_line && cause_line == Some(comment.line - 1);
                names_cause(&comment.text) || continues
            }
        };
        if comment.kind == Kind::Line && fine {
            cause_line = Some(comment.line);
        }
        if !fine {
            out.push((comment.line, comment.kind, comment.text));
        }
    }
    Ok(out)
}

fn names_cause(text: &str) -> bool {
    let body = text.trim_start_matches('/').trim();
    body.contains("https://")
        || body.starts_with("SPDX-License-Identifier:")
        || EXTERNAL_CAUSES.iter().any(|cause| {
            body.strip_prefix(cause)
                .is_some_and(|rest| rest.starts_with(": "))
        })
}

fn comments(source: &str) -> Result<Vec<Comment>, String> {
    let lines: Vec<Vec<char>> = source.lines().map(|line| line.chars().collect()).collect();
    let mut masked: Vec<Vec<bool>> = lines.iter().map(|line| vec![false; line.len()]).collect();
    let stream: TokenStream = source
        .parse()
        .map_err(|e| format!("cannot tokenize: {e}"))?;
    let mut spans = Vec::new();
    literal_spans(stream, &mut spans);
    for (start, end) in spans {
        let first = &lines[start.line - 1];
        if first.get(start.column) == Some(&'/')
            && matches!(first.get(start.column + 1), Some('/' | '*'))
        {
            continue;
        }
        for line in start.line..=end.line {
            let row = &mut masked[line - 1];
            let from = if line == start.line { start.column } else { 0 };
            let to = if line == end.line {
                end.column.min(row.len())
            } else {
                row.len()
            };
            for cell in row.iter_mut().take(to).skip(from) {
                *cell = true;
            }
        }
    }
    let mut out = Vec::new();
    let (mut l, mut c) = (0, 0);
    while l < lines.len() {
        let line = &lines[l];
        if c >= line.len() {
            l += 1;
            c = 0;
            continue;
        }
        if masked[l][c] || line[c] != '/' {
            c += 1;
            continue;
        }
        let own_line = line[..c].iter().all(|ch| ch.is_whitespace());
        let text: String = line[c..].iter().collect();
        match line.get(c + 1) {
            Some('/') => {
                let doc = (text.starts_with("///") && !text.starts_with("////"))
                    || text.starts_with("//!");
                out.push(Comment {
                    line: l + 1,
                    kind: if doc { Kind::Doc } else { Kind::Line },
                    text,
                    own_line,
                });
                l += 1;
                c = 0;
            }
            Some('*') => {
                let doc = (text.starts_with("/**")
                    && !text.starts_with("/***")
                    && !text.starts_with("/**/"))
                    || text.starts_with("/*!");
                out.push(Comment {
                    line: l + 1,
                    kind: if doc { Kind::Doc } else { Kind::Block },
                    text,
                    own_line,
                });
                let mut depth = 1;
                c += 2;
                while depth > 0 && l < lines.len() {
                    let row = &lines[l];
                    if c + 1 >= row.len() {
                        l += 1;
                        c = 0;
                        continue;
                    }
                    match (row[c], row[c + 1]) {
                        ('/', '*') => {
                            depth += 1;
                            c += 2;
                        }
                        ('*', '/') => {
                            depth -= 1;
                            c += 2;
                        }
                        _ => c += 1,
                    }
                }
            }
            _ => c += 1,
        }
    }
    Ok(out)
}

fn literal_spans(stream: TokenStream, out: &mut Vec<(LineColumn, LineColumn)>) {
    for tree in stream {
        match tree {
            TokenTree::Group(group) => literal_spans(group.stream(), out),
            TokenTree::Literal(literal) => out.push((literal.span().start(), literal.span().end())),
            TokenTree::Ident(_) | TokenTree::Punct(_) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kinds(source: &str) -> Vec<(usize, Kind)> {
        comments(source)
            .unwrap()
            .into_iter()
            .map(|c| (c.line, c.kind))
            .collect()
    }

    fn rejected(source: &str) -> Vec<usize> {
        judge(source).unwrap().into_iter().map(|v| v.0).collect()
    }

    #[test]
    fn finds_comments_outside_literals_only() {
        let source = "fn f() -> &'static str {\n    let _c = '/';\n    let _r = r#\"// raw \"# ;\n    // a line\n    /// a doc\n    //// four slashes\n    /* a /* nested */ block */ \"https://x//y\"\n}\n//! inner\n";
        assert_eq!(
            kinds(source),
            vec![
                (4, Kind::Line),
                (5, Kind::Doc),
                (6, Kind::Line),
                (7, Kind::Block),
                (9, Kind::Doc)
            ]
        );
    }

    #[test]
    fn line_comments_must_name_an_external_cause() {
        let source = "fn f() {\n    // DuckDB: sorts +0 before -0,\n    // so the order ends early.\n    g();\n    // Narration.\n    // See https://github.com/duckdb/duckdb/issues/1\n    g(); // Snowflake : spaced wrong\n    /* block */\n    //// four slashes\n}\n";
        assert_eq!(rejected(source), vec![5, 7, 8, 9]);
    }

    #[test]
    fn rejects_the_comment_added_by_the_driver_path_change() {
        let source = "/// Whether a path is in a form Snowflake's drivers send.\npub fn driver_path(path: &str) -> bool {\n    // Python connector 5.x asks for a query's status at /monitoring/queries//<query id>.\n    path.is_empty()\n}\n";
        assert_eq!(rejected(source), vec![3]);
    }
}
