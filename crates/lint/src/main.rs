use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use proc_macro2::{LineColumn, TokenStream, TokenTree};
use syn::{Attribute, Fields, ImplItem, Item, TraitItem, UseTree, Visibility};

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
            Kind::Line => format!(
                "this line comment names no external cause. Delete it, or, when it explains behaviour forced by something we cannot change, start it with \"// <cause>: \" where <cause> is one of {} (add a new external system to EXTERNAL_CAUSES in crates/lint/src/main.rs), or link the issue that records the constraint with an https:// URL.",
                EXTERNAL_CAUSES.join(", ")
            ),
            Kind::Doc => "this doc comment is outside the crate's public API. Delete it: doc comments state the contract of an item reachable from a library crate's public API (a pub item in a pub module, or one re-exported with pub use); private items, tests and binaries carry none.".to_string(),
            Kind::Block => "block comments are not allowed. Delete it, or use one of the line comment forms.".to_string(),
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
    let mut allowed: HashMap<PathBuf, HashSet<usize>> = HashMap::new();
    let crates = root.join("crates");
    for entry in read_dir(&crates)? {
        let lib = entry.join("src").join("lib.rs");
        if lib.is_file() {
            allowed.extend(public_docs(&lib)?);
        }
    }
    let mut files = Vec::new();
    rust_files(root, &mut files)?;
    let mut violations = Vec::new();
    for path in files {
        let source = read(&path)?;
        let lines = allowed.get(&path);
        for (line, kind, text) in
            judge(&source, lines).map_err(|e| format!("{}: {e}", path.display()))?
        {
            violations.push(Violation {
                path: path.strip_prefix(root).unwrap_or(&path).to_path_buf(),
                line,
                kind,
                text,
            });
        }
    }
    violations.sort();
    Ok(violations)
}

fn read(path: &Path) -> Result<String, String> {
    std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))
}

fn read_dir(dir: &Path) -> Result<Vec<PathBuf>, String> {
    let mut entries = std::fs::read_dir(dir)
        .map_err(|e| format!("{}: {e}", dir.display()))?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("{}: {e}", dir.display()))?;
    entries.sort();
    Ok(entries)
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), String> {
    for path in read_dir(dir)? {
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

fn judge(
    source: &str,
    allowed: Option<&HashSet<usize>>,
) -> Result<Vec<(usize, Kind, String)>, String> {
    let mut out = Vec::new();
    let mut cause_line = None;
    for comment in comments(source)? {
        let fine = match comment.kind {
            Kind::Doc => allowed.is_some_and(|lines| lines.contains(&comment.line)),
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

#[derive(Default)]
struct Survey {
    reexports: HashSet<(Vec<String>, String)>,
    items: Vec<Candidate>,
    impls: Vec<(PathBuf, String, Vec<usize>)>,
    always: Vec<(PathBuf, Vec<usize>)>,
}

struct Candidate {
    file: PathBuf,
    module: Vec<String>,
    name: String,
    public: bool,
    module_public: bool,
    is_type: bool,
    docs: Vec<usize>,
}

fn public_docs(lib: &Path) -> Result<HashMap<PathBuf, HashSet<usize>>, String> {
    let mut survey = Survey::default();
    let file = parse(lib)?;
    survey
        .always
        .push((lib.to_path_buf(), doc_lines(&file.attrs)));
    let dir = lib.parent().unwrap_or(Path::new(".")).to_path_buf();
    walk(&file.items, lib, &dir, &[], true, &mut survey)?;
    let reachable = |c: &Candidate| {
        c.public
            && (c.module_public
                || survey
                    .reexports
                    .contains(&(c.module.clone(), c.name.clone()))
                || survey
                    .reexports
                    .contains(&(c.module.clone(), "*".to_string())))
    };
    let types: HashSet<&str> = survey
        .items
        .iter()
        .filter(|c| c.is_type && reachable(c))
        .map(|c| c.name.as_str())
        .collect();
    let mut allowed: HashMap<PathBuf, HashSet<usize>> = HashMap::new();
    let mut allow = |file: &Path, lines: &[usize]| {
        allowed
            .entry(file.to_path_buf())
            .or_default()
            .extend(lines.iter().copied());
    };
    for (file, lines) in &survey.always {
        allow(file, lines);
    }
    for candidate in survey.items.iter().filter(|c| reachable(c)) {
        allow(&candidate.file, &candidate.docs);
    }
    for (file, self_type, lines) in &survey.impls {
        if types.contains(self_type.as_str()) {
            allow(file, lines);
        }
    }
    Ok(allowed)
}

fn parse(path: &Path) -> Result<syn::File, String> {
    syn::parse_file(&read(path)?).map_err(|e| format!("{}: cannot parse: {e}", path.display()))
}

fn doc_lines(attrs: &[Attribute]) -> Vec<usize> {
    attrs
        .iter()
        .filter(|attr| attr.path().is_ident("doc"))
        .flat_map(|attr| {
            let span = syn::spanned::Spanned::span(attr);
            span.start().line..=span.end().line
        })
        .collect()
}

fn cfg_test(attrs: &[Attribute]) -> bool {
    attrs.iter().any(|attr| {
        attr.path().is_ident("cfg")
            && attr
                .parse_args::<syn::Ident>()
                .is_ok_and(|ident| ident == "test")
    })
}

fn is_pub(vis: &Visibility) -> bool {
    matches!(vis, Visibility::Public(_))
}

fn walk(
    items: &[Item],
    file: &Path,
    dir: &Path,
    module: &[String],
    module_public: bool,
    survey: &mut Survey,
) -> Result<(), String> {
    for item in items {
        let mut candidate = |name: String, public: bool, is_type: bool, docs: Vec<usize>| {
            survey.items.push(Candidate {
                file: file.to_path_buf(),
                module: module.to_vec(),
                name,
                public,
                module_public,
                is_type,
                docs,
            });
        };
        match item {
            Item::Const(i) => candidate(
                i.ident.to_string(),
                is_pub(&i.vis),
                false,
                doc_lines(&i.attrs),
            ),
            Item::Static(i) => candidate(
                i.ident.to_string(),
                is_pub(&i.vis),
                false,
                doc_lines(&i.attrs),
            ),
            Item::Fn(i) => candidate(
                i.sig.ident.to_string(),
                is_pub(&i.vis),
                false,
                doc_lines(&i.attrs),
            ),
            Item::Type(i) => candidate(
                i.ident.to_string(),
                is_pub(&i.vis),
                true,
                doc_lines(&i.attrs),
            ),
            Item::TraitAlias(i) => candidate(
                i.ident.to_string(),
                is_pub(&i.vis),
                true,
                doc_lines(&i.attrs),
            ),
            Item::Macro(i) => {
                let exported = i
                    .attrs
                    .iter()
                    .any(|attr| attr.path().is_ident("macro_export"));
                let name = i
                    .ident
                    .as_ref()
                    .map(ToString::to_string)
                    .unwrap_or_default();
                candidate(name, exported, false, doc_lines(&i.attrs));
                if exported {
                    survey
                        .always
                        .push((file.to_path_buf(), doc_lines(&i.attrs)));
                }
            }
            Item::Struct(i) => {
                let mut docs = doc_lines(&i.attrs);
                docs.extend(field_docs(&i.fields, false));
                candidate(i.ident.to_string(), is_pub(&i.vis), true, docs);
            }
            Item::Union(i) => {
                let mut docs = doc_lines(&i.attrs);
                for field in &i.fields.named {
                    if is_pub(&field.vis) {
                        docs.extend(doc_lines(&field.attrs));
                    }
                }
                candidate(i.ident.to_string(), is_pub(&i.vis), true, docs);
            }
            Item::Enum(i) => {
                let mut docs = doc_lines(&i.attrs);
                for variant in &i.variants {
                    docs.extend(doc_lines(&variant.attrs));
                    docs.extend(field_docs(&variant.fields, true));
                }
                candidate(i.ident.to_string(), is_pub(&i.vis), true, docs);
            }
            Item::Trait(i) => {
                let mut docs = doc_lines(&i.attrs);
                for trait_item in &i.items {
                    docs.extend(doc_lines(match trait_item {
                        TraitItem::Const(t) => &t.attrs,
                        TraitItem::Fn(t) => &t.attrs,
                        TraitItem::Type(t) => &t.attrs,
                        TraitItem::Macro(t) => &t.attrs,
                        _ => continue,
                    }));
                }
                candidate(i.ident.to_string(), is_pub(&i.vis), true, docs);
            }
            Item::Use(i) => {
                if is_pub(&i.vis) && module_public {
                    survey
                        .always
                        .push((file.to_path_buf(), doc_lines(&i.attrs)));
                }
                if is_pub(&i.vis) {
                    reexports(&i.tree, module, &mut Vec::new(), survey);
                }
            }
            Item::Impl(i) => {
                if i.trait_.is_some() || cfg_test(&i.attrs) {
                    continue;
                }
                let syn::Type::Path(self_type) = &*i.self_ty else {
                    continue;
                };
                let Some(last) = self_type.path.segments.last() else {
                    continue;
                };
                let mut docs = Vec::new();
                for impl_item in &i.items {
                    let (vis, attrs) = match impl_item {
                        ImplItem::Const(t) => (&t.vis, &t.attrs),
                        ImplItem::Fn(t) => (&t.vis, &t.attrs),
                        ImplItem::Type(t) => (&t.vis, &t.attrs),
                        _ => continue,
                    };
                    if is_pub(vis) {
                        docs.extend(doc_lines(attrs));
                    }
                }
                survey
                    .impls
                    .push((file.to_path_buf(), last.ident.to_string(), docs));
            }
            Item::Mod(i) => {
                if cfg_test(&i.attrs) {
                    continue;
                }
                let name = i.ident.to_string();
                let public = is_pub(&i.vis);
                let mut child = module.to_vec();
                child.push(name.clone());
                let child_public = module_public && public;
                let mut docs = doc_lines(&i.attrs);
                if let Some((_, items)) = &i.content {
                    candidate(name.clone(), public, false, docs);
                    walk(items, file, &dir.join(&name), &child, child_public, survey)?;
                    continue;
                }
                let flat = dir.join(format!("{name}.rs"));
                let path = if flat.is_file() {
                    flat
                } else {
                    dir.join(&name).join("mod.rs")
                };
                let parsed = parse(&path)?;
                if child_public {
                    survey.always.push((path.clone(), doc_lines(&parsed.attrs)));
                } else {
                    docs.clear();
                }
                candidate(name.clone(), public, false, docs);
                let child_dir = if path.ends_with("mod.rs") {
                    path.parent().unwrap_or(dir).to_path_buf()
                } else {
                    dir.join(&name)
                };
                walk(
                    &parsed.items,
                    &path,
                    &child_dir,
                    &child,
                    child_public,
                    survey,
                )?;
            }
            _ => {}
        }
    }
    Ok(())
}

fn field_docs(fields: &Fields, all: bool) -> Vec<usize> {
    fields
        .iter()
        .filter(|field| all || is_pub(&field.vis))
        .flat_map(|field| doc_lines(&field.attrs))
        .collect()
}

fn reexports(tree: &UseTree, module: &[String], prefix: &mut Vec<String>, survey: &mut Survey) {
    let mut record = |prefix: &[String], name: String| {
        let mut path = Vec::new();
        let mut segments = prefix.iter().peekable();
        match segments.peek().map(|s| s.as_str()) {
            Some("crate") => {
                segments.next();
            }
            Some("self") => {
                segments.next();
                path.extend_from_slice(module);
            }
            Some("super") => {
                path.extend_from_slice(module);
                while segments.peek().map(|s| s.as_str()) == Some("super") {
                    segments.next();
                    path.pop();
                }
            }
            _ => path.extend_from_slice(module),
        }
        path.extend(segments.cloned());
        survey.reexports.insert((path, name));
    };
    match tree {
        UseTree::Path(path) => {
            prefix.push(path.ident.to_string());
            reexports(&path.tree, module, prefix, survey);
            prefix.pop();
        }
        UseTree::Name(name) => record(prefix, name.ident.to_string()),
        UseTree::Rename(rename) => record(prefix, rename.ident.to_string()),
        UseTree::Glob(_) => record(prefix, "*".to_string()),
        UseTree::Group(group) => {
            for item in &group.items {
                reexports(item, module, prefix, survey);
            }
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
        let source = "fn f() {\n    // DuckDB: sorts +0 before -0,\n    // so the order ends early.\n    g();\n    // Narration.\n    // See https://github.com/duckdb/duckdb/issues/1\n    g(); // Snowflake : spaced wrong\n}\n";
        let lines: Vec<usize> = judge(source, None)
            .unwrap()
            .into_iter()
            .map(|v| v.0)
            .collect();
        assert_eq!(lines, vec![5, 7]);
    }

    #[test]
    fn rejects_the_comments_added_by_the_driver_path_change() {
        let source = "/// Whether a path has no dot segments, empty segments (so no trailing slash), percent escapes,\n/// semicolons or backslashes.\nfn plain_path(path: &str) -> bool {\n    // Python connector 5.x asks for a query's status at /monitoring/queries//<query id>.\n    path.is_empty()\n}\n";
        let found = judge(source, Some(&HashSet::new())).unwrap();
        let found: Vec<(usize, Kind)> = found.into_iter().map(|v| (v.0, v.1)).collect();
        assert_eq!(found, vec![(1, Kind::Doc), (2, Kind::Doc), (4, Kind::Line)]);
    }

    #[test]
    fn allows_doc_comments_only_on_the_public_api() {
        let dir = std::env::temp_dir().join(format!("superheavy-lint-{}", std::process::id()));
        let src = dir.join("crates").join("demo").join("src");
        std::fs::create_dir_all(src.join("open")).unwrap();
        std::fs::write(
            src.join("lib.rs"),
            "//! Crate contract.\nmod inner;\npub mod open;\npub use inner::Exported;\n/// Private.\nfn helper() {}\n",
        )
        .unwrap();
        std::fs::write(
            src.join("inner.rs"),
            "/// Exported.\npub struct Exported {\n    /// Public field.\n    pub a: u8,\n    /// Private field.\n    b: u8,\n}\n/// Hidden.\npub struct Hidden;\nimpl Exported {\n    /// Public method.\n    pub fn f(&self) {}\n    /// Private method.\n    fn g(&self) {}\n}\nimpl Hidden {\n    /// Method of an unreachable type.\n    pub fn h(&self) {}\n}\n",
        )
        .unwrap();
        std::fs::write(
            src.join("open").join("mod.rs"),
            "//! Module contract.\n/// Open.\npub enum Open {\n    /// Variant.\n    A,\n}\n/// Crate only.\npub(crate) fn c() {}\n#[cfg(test)]\nmod tests {\n    /// Test helper.\n    pub fn t() {}\n}\n",
        )
        .unwrap();
        std::fs::create_dir_all(dir.join("crates").join("demo").join("tests")).unwrap();
        std::fs::write(
            dir.join("crates").join("demo").join("tests").join("it.rs"),
            "/// Test.\n#[test]\nfn t() {}\n",
        )
        .unwrap();
        let found: Vec<String> = check(&dir)
            .unwrap()
            .into_iter()
            .map(|v| format!("{}:{}", v.path.display(), v.line))
            .collect();
        std::fs::remove_dir_all(&dir).unwrap();
        let expected = [
            "crates/demo/src/inner.rs:5",
            "crates/demo/src/inner.rs:8",
            "crates/demo/src/inner.rs:13",
            "crates/demo/src/inner.rs:17",
            "crates/demo/src/lib.rs:5",
            "crates/demo/src/open/mod.rs:7",
            "crates/demo/src/open/mod.rs:11",
            "crates/demo/tests/it.rs:1",
        ];
        assert_eq!(found, expected);
    }
}
