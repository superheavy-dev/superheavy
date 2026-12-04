use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

use proc_macro2::{LineColumn, TokenStream, TokenTree};
use syn::spanned::Spanned;
use syn::{Attribute, Fields, ImplItem, Item, TraitItem};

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
            Kind::Line => format!(
                "this line comment names no external cause. Delete it, or, when it explains behaviour forced by something we cannot change, start it with \"// <cause>: \" where <cause> is one of {} (add a new external system to EXTERNAL_CAUSES in crates/lint/src/main.rs), or link the issue that records the constraint with an https:// URL.",
                EXTERNAL_CAUSES.join(", ")
            ),
            Kind::Doc => "this doc comment is not on a library crate's public API, as rustc sees it (an item a downstream crate can name, or a reachable type it cannot name and that type's pub members). Delete it. If callers rely on what it says, put the contract on the public item they call instead; private items, cfg(test) items, tests and binaries carry no doc comments.".to_string(),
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

fn check(root: &Path, target: &Path) -> Result<Vec<Violation>, String> {
    let mut files = Vec::new();
    rust_files(root, root, target, &mut files)?;
    let mut scanned = Vec::new();
    for relative in files {
        let source = read(&root.join(&relative))?;
        let comments = comments(&source).map_err(|e| format!("{}: {e}", relative.display()))?;
        scanned.push((relative, source, comments));
    }
    let reports = compiler_reports(root, target, &scanned)?;
    let mut models = HashMap::new();
    for (relative, source, _) in &scanned {
        let file = syn::parse_file(source)
            .map_err(|e| format!("{}: cannot parse: {e}", relative.display()))?;
        models.insert(relative.clone(), model(root, relative, &file));
    }
    let mut violations = Vec::new();
    for (relative, _, comments) in scanned {
        let allowed = allowed_docs(&relative, &models, &reports);
        let mut cause_line = None;
        for comment in comments {
            let line = comment.start.line;
            let fine = match comment.kind {
                Kind::Doc => allowed.contains(&line),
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
                violations.push(Violation {
                    path: relative.clone(),
                    line,
                    kind: comment.kind,
                    text: comment.text,
                });
            }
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

fn skipped(path: &Path, target: &Path) -> bool {
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    name == "target" || name == ".git" || path == target
}

fn rust_files(
    root: &Path,
    dir: &Path,
    target: &Path,
    out: &mut Vec<PathBuf>,
) -> Result<(), String> {
    for path in read_dir(dir)? {
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if skipped(&path, target) || name.starts_with('.') {
            continue;
        }
        if path.is_dir() {
            rust_files(root, &path, target, out)?;
        } else if name.ends_with(".rs") {
            out.push(path.strip_prefix(root).unwrap_or(&path).to_path_buf());
        }
    }
    Ok(())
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

fn blank_docs(source: &str, comments: &[Comment]) -> String {
    let mut lines: Vec<Vec<char>> = source.lines().map(|line| line.chars().collect()).collect();
    for comment in comments.iter().filter(|c| c.kind == Kind::Doc) {
        for line in comment.start.line..=comment.end.line {
            let row = &mut lines[line - 1];
            let from = if line == comment.start.line {
                comment.start.column
            } else {
                0
            };
            let to = if line == comment.end.line {
                comment.end.column.min(row.len())
            } else {
                row.len()
            };
            for cell in row.iter_mut().take(to).skip(from) {
                *cell = ' ';
            }
        }
    }
    let mut out: String = lines
        .iter()
        .map(|line| line.iter().collect::<String>())
        .collect::<Vec<_>>()
        .join("\n");
    out.push('\n');
    out
}

#[derive(Default)]
struct Reports {
    crates: HashSet<PathBuf>,
    missing_docs: HashMap<PathBuf, Vec<usize>>,
    unnameable: HashMap<PathBuf, Vec<usize>>,
}

fn compiler_reports(
    root: &Path,
    target: &Path,
    scanned: &[(PathBuf, String, Vec<Comment>)],
) -> Result<Reports, String> {
    let copy = target.join("comment-lint").join("workspace");
    if copy.exists() {
        std::fs::remove_dir_all(&copy).map_err(|e| format!("{}: {e}", copy.display()))?;
    }
    copy_tree(root, root, &copy, target)?;
    for (relative, source, comments) in scanned {
        std::fs::write(copy.join(relative), blank_docs(source, comments))
            .map_err(|e| format!("{}: {e}", relative.display()))?;
    }
    let manifest = copy.join("Cargo.toml");
    let text = read(&manifest)?;
    let section = "[workspace.lints.rust]\n";
    if !text.contains(section) {
        return Err(format!(
            "{}: the workspace manifest needs a {} section, which every crate inherits with [lints] workspace = true",
            root.join("Cargo.toml").display(),
            section.trim()
        ));
    }
    let text = text.replacen(
        section,
        &format!("{section}missing_docs = \"warn\"\nunnameable_types = \"warn\"\n"),
        1,
    );
    std::fs::write(&manifest, text).map_err(|e| format!("{}: {e}", manifest.display()))?;
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let output = Command::new(cargo)
        .args([
            "check",
            "--workspace",
            "--lib",
            "--quiet",
            "--message-format=json",
        ])
        .current_dir(&copy)
        .env("CARGO_TARGET_DIR", target)
        .output()
        .map_err(|e| format!("cannot run cargo: {e}"))?;
    let mut reports = Reports::default();
    let mut errors = Vec::new();
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let Ok(message) = serde_json::from_str::<serde_json::Value>(line) else {
            continue;
        };
        if message["reason"] != "compiler-message" {
            continue;
        }
        let diagnostic = &message["message"];
        if diagnostic["level"] == "error" {
            errors.push(diagnostic["rendered"].as_str().unwrap_or("").to_string());
            continue;
        }
        let code = diagnostic["code"]["code"].as_str().unwrap_or("");
        let Some(span) = diagnostic["spans"]
            .as_array()
            .and_then(|spans| spans.iter().find(|span| span["is_primary"] == true))
        else {
            continue;
        };
        let file = PathBuf::from(span["file_name"].as_str().unwrap_or(""));
        let file = file.strip_prefix(&copy).unwrap_or(&file).to_path_buf();
        let line = span["line_start"].as_u64().unwrap_or(0) as usize;
        match code {
            "missing_docs" if diagnostic["message"] == "missing documentation for the crate" => {
                reports.crates.insert(file);
            }
            "missing_docs" => reports.missing_docs.entry(file).or_default().push(line),
            "unnameable_types" => reports.unnameable.entry(file).or_default().push(line),
            _ => {}
        }
    }
    if !output.status.success() {
        return Err(format!(
            "checking the library crates with their doc comments removed failed:\n{}{}",
            errors.join("\n"),
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    Ok(reports)
}

fn copy_tree(root: &Path, dir: &Path, copy: &Path, target: &Path) -> Result<(), String> {
    for path in read_dir(dir)? {
        if skipped(&path, target) {
            continue;
        }
        let destination = copy.join(path.strip_prefix(root).unwrap_or(&path));
        if path.is_dir() {
            std::fs::create_dir_all(&destination)
                .map_err(|e| format!("{}: {e}", destination.display()))?;
            copy_tree(root, &path, copy, target)?;
        } else {
            if let Some(parent) = destination.parent() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| format!("{}: {e}", parent.display()))?;
            }
            std::fs::copy(&path, &destination).map_err(|e| format!("{}: {e}", path.display()))?;
        }
    }
    Ok(())
}

struct Documented {
    docs: Vec<usize>,
    from: usize,
    to: usize,
}

struct TypeNode {
    scope: Vec<String>,
    name: String,
    from: usize,
    to: usize,
    docs: Vec<usize>,
}

#[derive(Default)]
struct Model {
    inner: Vec<usize>,
    documented: Vec<Documented>,
    types: Vec<TypeNode>,
    methods: Vec<(Vec<String>, String, Vec<usize>)>,
    modules: Vec<(PathBuf, usize, usize)>,
}

fn doc_lines(attrs: &[Attribute]) -> Vec<usize> {
    attrs
        .iter()
        .filter(|attr| attr.path().is_ident("doc"))
        .flat_map(|attr| attr.span().start().line..=attr.span().end().line)
        .collect()
}

fn is_pub(vis: &syn::Visibility) -> bool {
    matches!(vis, syn::Visibility::Public(_))
}

fn model(root: &Path, relative: &Path, file: &syn::File) -> Model {
    let mut model = Model {
        inner: doc_lines(&file.attrs),
        ..Model::default()
    };
    let parent = relative.parent().unwrap_or(Path::new("")).to_path_buf();
    let stem = relative.file_stem().and_then(|s| s.to_str()).unwrap_or("");
    let dir = if matches!(stem, "lib" | "main" | "mod") {
        parent.clone()
    } else {
        parent.join(stem)
    };
    walk(
        root,
        &file.items,
        &parent,
        &dir,
        &mut Vec::new(),
        &mut model,
    );
    model
}

fn walk(
    root: &Path,
    items: &[Item],
    file_dir: &Path,
    dir: &Path,
    scope: &mut Vec<String>,
    model: &mut Model,
) {
    for item in items {
        let document = |model: &mut Model, attrs: &[Attribute], anchor: usize| {
            let docs = doc_lines(attrs);
            if let Some(&from) = docs.first() {
                model.documented.push(Documented {
                    docs,
                    from,
                    to: anchor,
                });
            }
        };
        let line = |ident: &syn::Ident| ident.span().start().line;
        let type_node =
            |model: &mut Model, attrs: &[Attribute], ident: &syn::Ident, members: Vec<usize>| {
                let mut docs = doc_lines(attrs);
                let to = line(ident);
                let from = docs.first().copied().unwrap_or(to);
                docs.extend(members);
                model.types.push(TypeNode {
                    scope: scope.clone(),
                    name: ident.to_string(),
                    from,
                    to,
                    docs,
                });
            };
        match item {
            Item::Const(i) => document(model, &i.attrs, line(&i.ident)),
            Item::Static(i) => document(model, &i.attrs, line(&i.ident)),
            Item::Fn(i) => document(model, &i.attrs, line(&i.sig.ident)),
            Item::Type(i) => document(model, &i.attrs, line(&i.ident)),
            Item::TraitAlias(i) => document(model, &i.attrs, line(&i.ident)),
            Item::ExternCrate(i) => document(model, &i.attrs, line(&i.ident)),
            Item::Use(i) => document(model, &i.attrs, i.use_token.span.start().line),
            Item::Macro(i) => {
                let anchor = i
                    .ident
                    .as_ref()
                    .map_or(i.mac.path.span().start().line, line);
                document(model, &i.attrs, anchor);
            }
            Item::Struct(i) => {
                document(model, &i.attrs, line(&i.ident));
                let members = fields(model, &i.fields, false);
                type_node(model, &i.attrs, &i.ident, members);
            }
            Item::Union(i) => {
                document(model, &i.attrs, line(&i.ident));
                let members = fields(model, &syn::Fields::Named(i.fields.clone()), false);
                type_node(model, &i.attrs, &i.ident, members);
            }
            Item::Enum(i) => {
                document(model, &i.attrs, line(&i.ident));
                let mut members = Vec::new();
                for variant in &i.variants {
                    document(model, &variant.attrs, line(&variant.ident));
                    members.extend(doc_lines(&variant.attrs));
                    members.extend(fields(model, &variant.fields, true));
                }
                type_node(model, &i.attrs, &i.ident, members);
            }
            Item::Trait(i) => {
                document(model, &i.attrs, line(&i.ident));
                let mut members = Vec::new();
                for trait_item in &i.items {
                    let (attrs, anchor) = match trait_item {
                        TraitItem::Const(t) => (&t.attrs, line(&t.ident)),
                        TraitItem::Fn(t) => (&t.attrs, line(&t.sig.ident)),
                        TraitItem::Type(t) => (&t.attrs, line(&t.ident)),
                        _ => continue,
                    };
                    document(model, attrs, anchor);
                    members.extend(doc_lines(attrs));
                }
                type_node(model, &i.attrs, &i.ident, members);
            }
            Item::Impl(i) => {
                if i.trait_.is_some() {
                    continue;
                }
                let syn::Type::Path(self_type) = &*i.self_ty else {
                    continue;
                };
                let Some(name) = self_type.path.segments.last().map(|s| s.ident.to_string()) else {
                    continue;
                };
                let mut docs = Vec::new();
                for impl_item in &i.items {
                    let (vis, attrs, anchor) = match impl_item {
                        ImplItem::Const(t) => (&t.vis, &t.attrs, line(&t.ident)),
                        ImplItem::Fn(t) => (&t.vis, &t.attrs, line(&t.sig.ident)),
                        ImplItem::Type(t) => (&t.vis, &t.attrs, line(&t.ident)),
                        _ => continue,
                    };
                    document(model, attrs, anchor);
                    if is_pub(vis) {
                        docs.extend(doc_lines(attrs));
                    }
                }
                model.methods.push((scope.clone(), name, docs));
            }
            Item::Mod(i) => {
                let anchor = line(&i.ident);
                document(model, &i.attrs, anchor);
                let name = i.ident.to_string();
                if let Some((_, items)) = &i.content {
                    scope.push(name.clone());
                    walk(
                        root,
                        items,
                        &dir.join(&name),
                        &dir.join(&name),
                        scope,
                        model,
                    );
                    scope.pop();
                    continue;
                }
                let path_attr = i.attrs.iter().find_map(|attr| match &attr.meta {
                    syn::Meta::NameValue(nv) if nv.path.is_ident("path") => match &nv.value {
                        syn::Expr::Lit(syn::ExprLit {
                            lit: syn::Lit::Str(s),
                            ..
                        }) => Some(s.value()),
                        _ => None,
                    },
                    _ => None,
                });
                let child = match path_attr {
                    Some(path) => file_dir.join(path),
                    None => {
                        let flat = dir.join(format!("{name}.rs"));
                        if root.join(&flat).is_file() {
                            flat
                        } else {
                            dir.join(&name).join("mod.rs")
                        }
                    }
                };
                let from = doc_lines(&i.attrs).first().copied().unwrap_or(anchor);
                model.modules.push((normalize(&child), from, anchor));
            }
            _ => {}
        }
    }
}

fn fields(model: &mut Model, fields: &Fields, all: bool) -> Vec<usize> {
    let mut members = Vec::new();
    for field in fields {
        let anchor = field.ident.as_ref().map_or_else(
            || field.ty.span().start().line,
            |ident| ident.span().start().line,
        );
        let docs = doc_lines(&field.attrs);
        if let Some(&from) = docs.first() {
            model.documented.push(Documented {
                docs: docs.clone(),
                from,
                to: anchor,
            });
        }
        if all || is_pub(&field.vis) {
            members.extend(docs);
        }
    }
    members
}

fn normalize(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::ParentDir => {
                out.pop();
            }
            std::path::Component::CurDir => {}
            other => out.push(other),
        }
    }
    out
}

fn allowed_docs(
    relative: &Path,
    models: &HashMap<PathBuf, Model>,
    reports: &Reports,
) -> HashSet<usize> {
    let mut allowed = HashSet::new();
    let Some(model) = models.get(relative) else {
        return allowed;
    };
    let hit = |lines: Option<&Vec<usize>>, from: usize, to: usize| {
        lines.is_some_and(|lines| lines.iter().any(|line| (from..=to).contains(line)))
    };
    let missing = reports.missing_docs.get(relative);
    let unnameable = reports.unnameable.get(relative);
    let module_exported = reports.crates.contains(relative)
        || models.iter().any(|(parent, parent_model)| {
            parent_model.modules.iter().any(|(child, from, to)| {
                child == relative && hit(reports.missing_docs.get(parent), *from, *to)
            })
        });
    if module_exported {
        allowed.extend(&model.inner);
    }
    for documented in &model.documented {
        if hit(missing, documented.from, documented.to) {
            allowed.extend(&documented.docs);
        }
    }
    for node in &model.types {
        if !hit(unnameable, node.from, node.to) {
            continue;
        }
        allowed.extend(&node.docs);
        for (scope, name, docs) in &model.methods {
            if *scope == node.scope && *name == node.name {
                allowed.extend(docs);
            }
        }
    }
    allowed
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

    struct Fixture(PathBuf);

    impl Fixture {
        fn new(name: &str, files: &[(&str, &str)]) -> Self {
            let root =
                std::env::temp_dir().join(format!("superheavy-lint-{name}-{}", std::process::id()));
            if root.exists() {
                std::fs::remove_dir_all(&root).unwrap();
            }
            let mut all = vec![
                (
                    "Cargo.toml",
                    "[workspace]\nresolver = \"3\"\nmembers = [\"crates/*\"]\n\n[workspace.lints.rust]\nunsafe_code = \"forbid\"\n",
                ),
                (
                    "crates/demo/Cargo.toml",
                    "[package]\nname = \"demo\"\nversion = \"0.0.0\"\nedition = \"2024\"\n\n[lints]\nworkspace = true\n",
                ),
            ];
            all.extend_from_slice(files);
            for (path, content) in all {
                let path = root.join(path);
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                std::fs::write(path, content).unwrap();
            }
            Fixture(root)
        }

        fn violations(&self) -> Vec<String> {
            check(&self.0, &self.0.join("target"))
                .unwrap()
                .into_iter()
                .map(|v| format!("{}:{}", v.path.display(), v.line))
                .collect()
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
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
    fn blanking_keeps_every_line_and_column() {
        let source =
            "/// Doc.\nfn f() {}\n/** Block\n doc */\nconst S: &str = \"/// not a doc\";\n";
        let blanked = blank_docs(source, &comments(source).unwrap());
        assert_eq!(
            blanked,
            "        \nfn f() {}\n         \n       \nconst S: &str = \"/// not a doc\";\n"
        );
    }

    #[test]
    fn line_comments_must_name_an_external_cause() {
        let fixture = Fixture::new(
            "line",
            &[(
                "crates/demo/src/lib.rs",
                "fn f() {\n    // DuckDB: sorts +0 before -0,\n    // so the order ends early.\n    g();\n    // Narration.\n    // See https://github.com/duckdb/duckdb/issues/1\n    g(); // Snowflake : spaced wrong\n    /* block */\n}\nfn g() {}\n",
            )],
        );
        assert_eq!(
            fixture.violations(),
            [
                "crates/demo/src/lib.rs:5",
                "crates/demo/src/lib.rs:7",
                "crates/demo/src/lib.rs:8"
            ]
        );
    }

    #[test]
    fn rejects_the_comments_added_by_the_driver_path_change() {
        let fixture = Fixture::new(
            "driver-path",
            &[(
                "crates/demo/src/lib.rs",
                "/// Whether a path has no dot segments, empty segments (so no trailing slash), percent escapes,\n/// semicolons or backslashes.\nfn plain_path(path: &str) -> bool {\n    // Python connector 5.x asks for a query's status at /monitoring/queries//<query id>.\n    path.is_empty()\n}\n/// Whether a path is in a form Snowflake's drivers send.\npub fn driver_path(path: &str) -> bool {\n    plain_path(path)\n}\n",
            )],
        );
        assert_eq!(
            fixture.violations(),
            [
                "crates/demo/src/lib.rs:1",
                "crates/demo/src/lib.rs:2",
                "crates/demo/src/lib.rs:4"
            ]
        );
    }

    #[test]
    fn rejects_docs_that_no_downstream_caller_can_reach() {
        let fixture = Fixture::new(
            "private",
            &[(
                "crates/demo/src/lib.rs",
                "mod hidden {\n    mod detail {\n        /// Internal helper.\n        pub fn helper() {}\n    }\n    pub use detail::helper;\n}\n#[cfg(test)]\n/// Test-only helper.\npub fn test_helper() {}\npub struct Same;\nmod private_type {\n    struct Same;\n    impl Same {\n        /// This method isn't on the public Same.\n        pub fn helper() {}\n    }\n}\n",
            )],
        );
        assert_eq!(
            fixture.violations(),
            [
                "crates/demo/src/lib.rs:3",
                "crates/demo/src/lib.rs:9",
                "crates/demo/src/lib.rs:15"
            ]
        );
    }

    #[test]
    fn accepts_docs_on_re_exported_and_signature_reachable_items() {
        let fixture = Fixture::new(
            "public",
            &[(
                "crates/demo/src/lib.rs",
                "//! Crate contract.\nmod hidden {\n    pub mod api {\n        /// Returns 42.\n        pub fn answer() -> u8 { 42 }\n    }\n    /// Output of make.\n    pub struct Output {\n        /// Public field.\n        pub value: u8,\n    }\n    impl Output {\n        /// Returns 42.\n        pub fn answer(self) -> u8 { 42 }\n    }\n}\npub use hidden::api as exported;\n/// Makes an output.\npub fn make() -> hidden::Output { hidden::Output { value: 0 } }\n",
            )],
        );
        assert_eq!(fixture.violations(), Vec::<String>::new());
    }

    #[test]
    fn follows_path_attributes_and_rejects_tests_and_private_members() {
        let fixture = Fixture::new(
            "custom",
            &[
                (
                    "crates/demo/src/lib.rs",
                    "#[path = \"public.rs\"]\npub mod exported;\nmod inner;\npub use inner::Exported;\n",
                ),
                (
                    "crates/demo/src/public.rs",
                    "//! Public module contract.\npub const ANSWER: u8 = 42;\n",
                ),
                (
                    "crates/demo/src/inner.rs",
                    "//! Private module.\n/// Exported.\npub struct Exported {\n    /// Public field.\n    pub a: u8,\n    /// Private field.\n    b: u8,\n}\nimpl Exported {\n    /// Public method.\n    pub fn f(&self) -> u8 { self.b }\n    /// Private method.\n    fn g(&self) {}\n}\nimpl Clone for Exported {\n    /// Trait impl.\n    fn clone(&self) -> Self { Exported { a: self.a, b: self.b } }\n}\n",
                ),
                ("crates/demo/tests/it.rs", "/// Test.\n#[test]\nfn t() {}\n"),
            ],
        );
        assert_eq!(
            fixture.violations(),
            [
                "crates/demo/src/inner.rs:1",
                "crates/demo/src/inner.rs:6",
                "crates/demo/src/inner.rs:12",
                "crates/demo/src/inner.rs:16",
                "crates/demo/tests/it.rs:1",
            ]
        );
    }
}
