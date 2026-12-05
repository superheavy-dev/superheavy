mod docs;

use std::fmt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use proc_macro2::{LineColumn, TokenStream, TokenTree};

const EXTERNAL_CAUSES: &[&str] = &["Snowflake", "DuckDB", "Iceberg", "Parquet", "Arrow", "S3"];

fn main() -> ExitCode {
    let root = std::env::args_os()
        .nth(1)
        .map_or_else(|| PathBuf::from("."), PathBuf::from);
    let target =
        std::env::var_os("CARGO_TARGET_DIR").map_or_else(|| root.join("target"), PathBuf::from);
    match check(&root, &target) {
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
    start: LineColumn,
    end: LineColumn,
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
            Kind::Doc => "this doc comment is not on the library's public API as rustc sees it: an item another crate can name, a pub member of a type another crate can reach, or an exported module. Delete it. If callers rely on what it says, put it on the public item they call; private items, pub items reachable only inside their crate, cfg(test) code and code behind no cargo feature carry no doc comments.".to_string(),
            Kind::Line => format!(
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

struct Source {
    relative: PathBuf,
    text: String,
    comments: Vec<Comment>,
}

fn check(root: &Path, target: &Path) -> Result<Vec<Violation>, String> {
    let mut files = Vec::new();
    let skip = std::fs::canonicalize(target).unwrap_or_default();
    rust_files(root, &skip, &mut files)?;
    let mut sources = Vec::new();
    for path in files {
        let text =
            std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        let relative = path.strip_prefix(root).unwrap_or(&path).to_path_buf();
        let comments = comments(&text).map_err(|e| format!("{}: {e}", relative.display()))?;
        sources.push(Source {
            relative,
            text,
            comments,
        });
    }
    let public = docs::public(root, target, &sources)?;
    let mut violations = Vec::new();
    for (file, source) in sources.iter().enumerate() {
        let checked = docs::in_library(&source.relative);
        let doc_fine = |index: usize| !checked || public.contains(&(file, index));
        for index in judge(&source.comments, doc_fine) {
            let comment = &source.comments[index];
            violations.push(Violation {
                path: source.relative.clone(),
                line: comment.start.line,
                kind: comment.kind,
                text: comment.text.clone(),
            });
        }
    }
    violations.sort();
    Ok(violations)
}

fn rust_files(dir: &Path, target: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
    let mut entries = std::fs::read_dir(dir)
        .map_err(|e| format!("{}: {e}", dir.display()))?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("{}: {e}", dir.display()))?;
    entries.sort();
    for path in entries {
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if name.starts_with('.')
            || name == "target"
            || std::fs::canonicalize(&path).is_ok_and(|path| path == target)
        {
            continue;
        }
        if path.is_dir() {
            rust_files(&path, target, out)?;
        } else if name.ends_with(".rs") {
            out.push(path);
        }
    }
    Ok(())
}

fn judge(comments: &[Comment], doc_fine: impl Fn(usize) -> bool) -> Vec<usize> {
    let mut out = Vec::new();
    let mut cause_line = None;
    for (index, comment) in comments.iter().enumerate() {
        let line = comment.start.line;
        let fine = match comment.kind {
            Kind::Doc => doc_fine(index),
            Kind::Block => false,
            Kind::Line => {
                let continues = comment.own_line && cause_line == Some(line - 1);
                names_cause(&comment.text) || continues
            }
        };
        if comment.kind == Kind::Line && fine {
            cause_line = Some(line);
        }
        if !fine {
            out.push(index);
        }
    }
    out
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
        let start = LineColumn {
            line: l + 1,
            column: c,
        };
        match line.get(c + 1) {
            Some('/') => {
                let doc = (text.starts_with("///") && !text.starts_with("////"))
                    || text.starts_with("//!");
                out.push(Comment {
                    start,
                    end: LineColumn {
                        line: l + 1,
                        column: line.len(),
                    },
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
                out.push(Comment {
                    start,
                    end: LineColumn {
                        line: l + 1,
                        column: c,
                    },
                    kind: if doc { Kind::Doc } else { Kind::Block },
                    text,
                    own_line,
                });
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
            .map(|c| (c.start.line, c.kind))
            .collect()
    }

    fn rejected(source: &str) -> Vec<usize> {
        let comments = comments(source).unwrap();
        judge(&comments, |_| true)
            .into_iter()
            .map(|index| comments[index].start.line)
            .collect()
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

    fn lint(name: &str, files: &[(&str, &str)]) -> Vec<String> {
        lint_into(name, "target", 1, files).unwrap()
    }

    fn lint_into(
        name: &str,
        target: &str,
        runs: usize,
        files: &[(&str, &str)],
    ) -> Result<Vec<String>, String> {
        let root =
            std::env::temp_dir().join(format!("superheavy-lint-{}-{name}", std::process::id()));
        let manifests = [
            (
                "Cargo.toml",
                "[workspace]\nmembers = [\"crates/demo\"]\nresolver = \"3\"\n",
            ),
            (
                "crates/demo/Cargo.toml",
                "[package]\nname = \"demo\"\nversion = \"0.0.0\"\nedition = \"2024\"\n\n[features]\nextra = []\n",
            ),
        ];
        for (path, text) in manifests.iter().chain(files) {
            let path = root.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, text).unwrap();
        }
        let mut violations = Ok(Vec::new());
        for _ in 0..runs {
            violations = check(&root, &root.join(target));
            if violations.is_err() {
                break;
            }
        }
        std::fs::remove_dir_all(&root).unwrap();
        Ok(violations?
            .into_iter()
            .map(|v| format!("{}:{}", v.path.to_string_lossy().replace('\\', "/"), v.line))
            .collect())
    }

    #[test]
    fn accepts_inner_docs_of_an_inline_public_module() {
        let lib = "//! Crate contract,\n//! over two lines.\npub mod api {\n    //! Treat ANSWER\n    //! as a lower bound.\n    pub const ANSWER: u8 = 42;\n}\n";
        assert_eq!(
            lint("inline", &[("crates/demo/src/lib.rs", lib)]),
            Vec::<String>::new()
        );
    }

    #[test]
    fn accepts_docs_on_a_public_re_export_of_a_private_item() {
        let lib = "mod wire {\n    pub fn value() -> u64 {\n        42\n    }\n}\n\n/// Returns a value in bytes.\npub use wire::value as api_value;\n";
        assert_eq!(
            lint("reexport", &[("crates/demo/src/lib.rs", lib)]),
            Vec::<String>::new()
        );
    }

    #[test]
    fn rejects_a_test_only_method_on_a_type_reachable_only_through_a_signature() {
        let lib = "mod hidden {\n    pub struct Output;\n    impl Output {\n        #[cfg(test)]\n        /// Test-only method.\n        pub fn test_helper(&self) {}\n    }\n}\npub fn make() -> hidden::Output {\n    hidden::Output\n}\n";
        assert_eq!(
            lint("test-only", &[("crates/demo/src/lib.rs", lib)]),
            ["crates/demo/src/lib.rs:5"]
        );
    }

    #[test]
    fn rejects_docs_that_no_other_crate_can_reach() {
        let lib = "mod hidden {\n    mod detail {\n        /// Internal helper.\n        pub fn helper() {}\n    }\n    pub use detail::helper;\n}\n#[cfg(test)]\n/// Test-only helper.\npub fn test_helper() {}\npub struct Same;\nmod private_type {\n    struct Same;\n    impl Same {\n        /// This method isn't on the public Same.\n        pub fn helper() {}\n    }\n}\n";
        assert_eq!(
            lint("private", &[("crates/demo/src/lib.rs", lib)]),
            [
                "crates/demo/src/lib.rs:3",
                "crates/demo/src/lib.rs:9",
                "crates/demo/src/lib.rs:15"
            ]
        );
    }

    #[test]
    fn accepts_docs_on_re_exported_and_signature_reachable_items() {
        let lib = "//! Crate contract.\nmod hidden {\n    pub mod api {\n        /// Returns 42.\n        pub fn answer() -> u8 { 42 }\n    }\n    /// Output of make.\n    pub struct Output {\n        /// Public field.\n        pub value: u8,\n    }\n    impl Output {\n        /// Returns 42.\n        pub fn answer(self) -> u8 { 42 }\n    }\n}\npub use hidden::api as exported;\n/// Makes an output.\npub fn make() -> hidden::Output { hidden::Output { value: 0 } }\n";
        assert_eq!(
            lint("public", &[("crates/demo/src/lib.rs", lib)]),
            Vec::<String>::new()
        );
    }

    #[test]
    fn follows_path_attributes_and_rejects_private_members() {
        let lib =
            "#[path = \"public.rs\"]\npub mod exported;\nmod inner;\npub use inner::Exported;\n";
        let public = "//! Public module contract.\npub const ANSWER: u8 = 42;\n";
        let inner = "//! Private module.\n/// Exported.\npub struct Exported {\n    /// Public field.\n    pub a: u8,\n    /// Private field.\n    b: u8,\n}\nimpl Exported {\n    /// Public method.\n    pub fn f(&self) -> u8 { self.b }\n    /// Private method.\n    fn g(&self) {}\n}\nimpl Clone for Exported {\n    /// Trait impl.\n    fn clone(&self) -> Self { Exported { a: self.a, b: self.b } }\n}\n";
        assert_eq!(
            lint(
                "custom",
                &[
                    ("crates/demo/src/lib.rs", lib),
                    ("crates/demo/src/public.rs", public),
                    ("crates/demo/src/inner.rs", inner),
                ]
            ),
            [
                "crates/demo/src/inner.rs:1",
                "crates/demo/src/inner.rs:6",
                "crates/demo/src/inner.rs:12",
                "crates/demo/src/inner.rs:16",
            ]
        );
    }

    #[test]
    fn rejects_test_modules_and_items_public_only_inside_the_crate() {
        let lib = "mod plan;\npub use plan::Plan;\n/// Builds a plan.\npub fn build() -> Plan {\n    plan::build()\n}\n/// Crate-visible.\npub(crate) fn visible() {}\n#[cfg(test)]\nmod tests {\n    //! Tests.\n    /// Fixture.\n    pub fn fixture() {}\n}\n";
        let plan = "/// A plan.\npub struct Plan;\n/// Builds a plan for this crate only.\npub fn build() -> Plan {\n    Plan\n}\n";
        let tests = "/// An integration test.\n#[test]\nfn t() {}\n";
        assert_eq!(
            lint(
                "crate-only",
                &[
                    ("crates/demo/src/lib.rs", lib),
                    ("crates/demo/src/plan.rs", plan),
                    ("crates/demo/tests/it.rs", tests),
                ]
            ),
            [
                "crates/demo/src/lib.rs:7",
                "crates/demo/src/lib.rs:11",
                "crates/demo/src/lib.rs:12",
                "crates/demo/src/plan.rs:3",
            ]
        );
    }

    #[test]
    fn runs_again_with_a_target_directory_inside_the_workspace() {
        let lib = "//! Crate contract.\n/// A contract.\npub fn f() {}\nfn g() {}\n";
        assert_eq!(
            lint_into(
                "artifacts",
                "artifacts",
                2,
                &[("crates/demo/src/lib.rs", lib)]
            )
            .unwrap(),
            Vec::<String>::new()
        );
    }

    #[test]
    fn checks_a_module_that_an_integration_test_includes() {
        let lib = "//! Crate contract.\nmod cache;\npub use cache::Cache;\n";
        let cache = "/// A cache.\npub struct Cache;\n/// Internal helper.\nfn helper() {}\n";
        let tests = "mod copy {\n    include!(concat!(env!(\"CARGO_MANIFEST_DIR\"), \"/src/cache.rs\"));\n}\n#[test]\nfn t() {\n    let _ = copy::Cache;\n}\n";
        assert_eq!(
            lint(
                "include",
                &[
                    ("crates/demo/src/lib.rs", lib),
                    ("crates/demo/src/cache.rs", cache),
                    ("crates/demo/tests/it.rs", tests),
                ]
            ),
            ["crates/demo/src/cache.rs:3"]
        );
    }

    #[test]
    fn fails_when_a_build_script_stops_a_library_from_being_checked() {
        let lib = "//! Crate contract.\nmod cache;\n/// Returns 42.\npub use cache::f;\n";
        let cache = "pub fn f() -> u8 {\n    42\n}\n";
        let build =
            "mod cache {\n    include!(\"src/cache.rs\");\n}\nfn main() {\n    cache::f();\n}\n";
        let result = lint_into(
            "build-script",
            "target",
            1,
            &[
                ("crates/demo/src/lib.rs", lib),
                ("crates/demo/src/cache.rs", cache),
                ("crates/demo/build.rs", build),
            ],
        );
        assert!(
            result
                .as_ref()
                .is_err_and(|e| e.contains("could not compile the library crates")),
            "{result:?}"
        );
    }

    #[test]
    fn accepts_docs_behind_a_cargo_feature_or_its_absence() {
        let lib = "#[cfg(feature = \"extra\")]\n/// Extra contract.\npub fn extra() {}\n#[cfg(not(feature = \"extra\"))]\n/// Plain contract.\npub fn plain() {}\n";
        assert_eq!(
            lint("feature", &[("crates/demo/src/lib.rs", lib)]),
            Vec::<String>::new()
        );
    }
}
