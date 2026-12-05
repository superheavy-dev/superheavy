use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::path::Path;
use std::process::Command;

use proc_macro2::{Delimiter, LineColumn, TokenStream, TokenTree};
use serde_json::Value;

use crate::{Comment, Kind, Source};

const MARK: &str = "superheavy_doc_";
const LEVELS: &str = "#![cfg_attr(not(test), warn(missing_docs, unreachable_pub))]";

pub fn in_library(relative: &Path) -> bool {
    let parts: Vec<&str> = relative.iter().filter_map(|part| part.to_str()).collect();
    let Some(src) = parts.iter().position(|part| *part == "src") else {
        return false;
    };
    let rest = &parts[src + 1..];
    rest != ["main.rs"] && rest.first() != Some(&"bin")
}

pub fn public(
    root: &Path,
    target: &Path,
    sources: &[Source],
) -> Result<HashSet<(usize, usize)>, String> {
    let mut sites = Vec::new();
    for (file, source) in sources.iter().enumerate() {
        if in_library(&source.relative) {
            for (index, comment) in source.comments.iter().enumerate() {
                if comment.kind == Kind::Doc {
                    sites.push((file, index));
                }
            }
        }
    }
    if sites.is_empty() {
        return Ok(HashSet::new());
    }
    let copy = target.join("comment-lint");
    if copy.exists() {
        std::fs::remove_dir_all(&copy).map_err(|e| format!("{}: {e}", copy.display()))?;
    }
    std::fs::create_dir_all(&copy).map_err(|e| format!("{}: {e}", copy.display()))?;
    let canonical =
        std::fs::canonicalize(target).map_err(|e| format!("{}: {e}", target.display()))?;
    copy_tree(root, &copy, &canonical)?;
    let mut owners = HashMap::new();
    for (file, source) in sources.iter().enumerate() {
        if !in_library(&source.relative) {
            continue;
        }
        let ids: Vec<(usize, &Comment)> = sites
            .iter()
            .enumerate()
            .filter(|(_, site)| site.0 == file)
            .map(|(id, site)| (id, &source.comments[site.1]))
            .collect();
        let text = marked(&source.text, &ids)?;
        let stream: TokenStream = text
            .parse()
            .map_err(|e| format!("{}: cannot tokenize: {e}", source.relative.display()))?;
        outer_owners(stream, &mut owners);
        let path = copy.join(&source.relative);
        std::fs::write(&path, text).map_err(|e| format!("{}: {e}", path.display()))?;
    }
    let public = classify(&copy, target, sources, &sites, &owners);
    std::fs::remove_dir_all(&copy).map_err(|e| format!("{}: {e}", copy.display()))?;
    public
}

fn classify(
    copy: &Path,
    target: &Path,
    sources: &[Source],
    sites: &[(usize, usize)],
    owners: &HashMap<usize, Owner>,
) -> Result<HashSet<(usize, usize)>, String> {
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let (features, libraries) = members(&cargo, &copy.join("Cargo.toml"))?;
    let mut configurations = vec![String::new()];
    if !features.is_empty() {
        configurations.push(features);
    }
    let mut public = HashSet::new();
    for features in configurations {
        let report = compile(&cargo, copy, target, &features, &libraries)?;
        for (id, &(file, index)) in sites.iter().enumerate() {
            if !report.compiled.contains(&id) {
                continue;
            }
            let path = slash(&sources[file].relative);
            let on_api = if inner(&sources[file].comments[index]) {
                report.modules.contains(&id)
            } else {
                owners.get(&id).is_some_and(|owner| {
                    let at = (path.clone(), owner.start.line, owner.start.column + 1);
                    report.missing.contains(&at)
                        || (owner.public
                            && !report.unreachable.iter().any(|(file, line, column)| {
                                *file == path
                                    && (*line, column - 1) >= (owner.start.line, owner.start.column)
                                    && (*line, column - 1) <= (owner.end.line, owner.end.column)
                            }))
                })
            };
            if on_api {
                public.insert((file, index));
            }
        }
    }
    Ok(public)
}

fn inner(comment: &Comment) -> bool {
    comment.text.starts_with("//!") || comment.text.starts_with("/*!")
}

fn slash(path: &Path) -> String {
    path.iter()
        .map(|part| part.to_string_lossy())
        .collect::<Vec<_>>()
        .join("/")
}

fn copy_tree(from: &Path, to: &Path, target: &Path) -> Result<(), String> {
    std::fs::create_dir_all(to).map_err(|e| format!("{}: {e}", to.display()))?;
    let entries = std::fs::read_dir(from).map_err(|e| format!("{}: {e}", from.display()))?;
    for entry in entries {
        let path = entry
            .map_err(|e| format!("{}: {e}", from.display()))?
            .path();
        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
        if (name.starts_with('.') && name != ".cargo")
            || name == "target"
            || name == "node_modules"
            || std::fs::canonicalize(&path).is_ok_and(|path| path == target)
        {
            continue;
        }
        let destination = to.join(name);
        if path.is_dir() {
            copy_tree(&path, &destination, target)?;
        } else {
            std::fs::copy(&path, &destination).map_err(|e| format!("{}: {e}", path.display()))?;
        }
    }
    Ok(())
}

fn marked(text: &str, sites: &[(usize, &Comment)]) -> Result<String, String> {
    let mut lines: Vec<Vec<char>> = text.lines().map(|line| line.chars().collect()).collect();
    let mut inserts: Vec<(LineColumn, u8, String)> =
        vec![(LineColumn { line: 1, column: 0 }, 0, LEVELS.to_string())];
    let stream: TokenStream = text.parse().map_err(|e| format!("cannot tokenize: {e}"))?;
    let mut blocks = Vec::new();
    braces(stream.clone(), &mut blocks);
    inline_modules(stream, &mut inserts);
    let scope = |at: LineColumn| {
        blocks
            .iter()
            .filter(|(open, close)| {
                (open.line, open.column) <= (at.line, at.column)
                    && (at.line, at.column) < (close.line, close.column)
            })
            .max_by_key(|(open, _)| (open.line, open.column))
            .map(|(open, _)| (open.line, open.column))
    };
    let mut scopes: Vec<(_, Vec<usize>)> = Vec::new();
    for &(id, comment) in sites.iter().filter(|(_, comment)| inner(comment)) {
        let key = scope(comment.start);
        match scopes.iter_mut().find(|(other, _)| *other == key) {
            Some((_, ids)) => ids.push(id),
            None => scopes.push((key, vec![id])),
        }
    }
    for &(id, comment) in sites {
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
        let mark = if inner(comment) {
            let tag = scopes
                .iter()
                .find(|(_, ids)| ids[0] == id)
                .map(|(_, ids)| {
                    let names: Vec<String> = ids.iter().map(|id| format!("{MARK}{id}")).collect();
                    format!(
                        "#![cfg_attr(not(test), warn(missing_docs, reason = \"{}\"))] ",
                        names.join(" ")
                    )
                })
                .unwrap_or_default();
            format!("{tag}#![cfg_attr(not(test), allow({MARK}{id}))]")
        } else {
            format!("#[cfg_attr(not(test), allow({MARK}{id}))]")
        };
        inserts.push((comment.start, 1, mark));
    }
    if lines.is_empty() {
        lines.push(Vec::new());
    }
    inserts.sort_by_key(|insert| std::cmp::Reverse((insert.0.line, insert.0.column, insert.1)));
    for (at, _, text) in inserts {
        let row = &mut lines[at.line - 1];
        let column = at.column.min(row.len());
        row.splice(column..column, text.chars());
    }
    let mut out = lines
        .iter()
        .map(|line| line.iter().collect::<String>())
        .collect::<Vec<_>>()
        .join("\n");
    out.push('\n');
    Ok(out)
}

fn braces(stream: TokenStream, out: &mut Vec<(LineColumn, LineColumn)>) {
    for token in stream {
        if let TokenTree::Group(group) = token {
            if group.delimiter() == Delimiter::Brace {
                out.push((group.span_open().start(), group.span_close().end()));
            }
            braces(group.stream(), out);
        }
    }
}

fn inline_modules(stream: TokenStream, out: &mut Vec<(LineColumn, u8, String)>) {
    let tokens: Vec<TokenTree> = stream.into_iter().collect();
    for (index, token) in tokens.iter().enumerate() {
        let TokenTree::Group(group) = token else {
            continue;
        };
        let is_module = index >= 2
            && matches!(&tokens[index - 2], TokenTree::Ident(ident) if ident == "mod")
            && matches!(&tokens[index - 1], TokenTree::Ident(_));
        if is_module && group.delimiter() == Delimiter::Brace {
            out.push((group.span_open().end(), 0, LEVELS.to_string()));
        }
        inline_modules(group.stream(), out);
    }
}

#[derive(Debug)]
struct Owner {
    start: LineColumn,
    end: LineColumn,
    public: bool,
}

fn outer_owners(stream: TokenStream, out: &mut HashMap<usize, Owner>) {
    let tokens: Vec<TokenTree> = stream.into_iter().collect();
    let mut pending = Vec::new();
    let mut index = 0;
    while index < tokens.len() {
        if let Some((length, mark)) = attribute(&tokens[index..]) {
            pending.extend(mark);
            index += length;
            continue;
        }
        if !pending.is_empty() {
            let rest = &tokens[index..];
            let start = rest[0].span().start();
            let public = matches!(&rest[0], TokenTree::Ident(ident) if ident == "pub")
                && !matches!(rest.get(1), Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Parenthesis);
            let is_use =
                public && matches!(rest.get(1), Some(TokenTree::Ident(ident)) if ident == "use");
            let end = rest
                .iter()
                .find(|token| {
                    is_use && matches!(token, TokenTree::Punct(punct) if punct.as_char() == ';')
                })
                .map_or(start, |token| token.span().start());
            for id in pending.drain(..) {
                out.insert(id, Owner { start, end, public });
            }
        }
        if let TokenTree::Group(group) = &tokens[index] {
            outer_owners(group.stream(), out);
        }
        index += 1;
    }
}

fn attribute(tokens: &[TokenTree]) -> Option<(usize, Option<usize>)> {
    let TokenTree::Punct(hash) = tokens.first()? else {
        return None;
    };
    if hash.as_char() != '#' {
        return None;
    }
    let (length, body) = match (tokens.get(1)?, tokens.get(2)) {
        (TokenTree::Group(group), _) if group.delimiter() == Delimiter::Bracket => (2, group),
        (TokenTree::Punct(bang), Some(TokenTree::Group(group)))
            if bang.as_char() == '!' && group.delimiter() == Delimiter::Bracket =>
        {
            return Some((3, None));
        }
        _ => return None,
    };
    Some((length, mark(body.stream())))
}

fn mark(stream: TokenStream) -> Option<usize> {
    stream.into_iter().find_map(|token| match token {
        TokenTree::Ident(name) => name.to_string().strip_prefix(MARK)?.parse().ok(),
        TokenTree::Group(group) => mark(group.stream()),
        TokenTree::Punct(_) | TokenTree::Literal(_) => None,
    })
}

#[derive(Default)]
struct Report {
    compiled: HashSet<usize>,
    modules: HashSet<usize>,
    missing: HashSet<(String, usize, usize)>,
    unreachable: Vec<(String, usize, usize)>,
}

fn members(cargo: &OsStr, manifest: &Path) -> Result<(String, HashSet<String>), String> {
    let output = Command::new(cargo)
        .args([
            "metadata",
            "--no-deps",
            "--format-version=1",
            "--manifest-path",
        ])
        .arg(manifest)
        .output()
        .map_err(|e| format!("cannot run cargo metadata: {e}"))?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into_owned());
    }
    let metadata: Value = serde_json::from_slice(&output.stdout)
        .map_err(|e| format!("cannot read cargo metadata: {e}"))?;
    let mut features = Vec::new();
    let mut libraries = HashSet::new();
    for package in metadata["packages"].as_array().into_iter().flatten() {
        let name = package["name"].as_str().unwrap_or("");
        if package["targets"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|target| is_library(&target["kind"]))
        {
            libraries.insert(package["id"].as_str().unwrap_or("").to_string());
        }
        for feature in package["features"].as_object().into_iter().flatten() {
            if feature.0 != "default" {
                features.push(format!("{name}/{}", feature.0));
            }
        }
    }
    Ok((features.join(","), libraries))
}

fn is_library(kinds: &Value) -> bool {
    kinds
        .as_array()
        .is_some_and(|kinds| kinds.iter().any(|kind| kind == "lib"))
}

fn is_independent(kinds: &Value) -> bool {
    kinds.as_array().is_some_and(|kinds| {
        !kinds.is_empty()
            && kinds.iter().all(|kind| {
                ["bin", "test", "bench", "example"]
                    .iter()
                    .any(|k| kind == k)
            })
    })
}

fn compile(
    cargo: &OsStr,
    copy: &Path,
    target: &Path,
    features: &str,
    libraries: &HashSet<String>,
) -> Result<Report, String> {
    let manifest = copy.join("Cargo.toml");
    let mut command = Command::new(cargo);
    command.args([
        "check",
        "--workspace",
        "--all-targets",
        "--quiet",
        "--keep-going",
        "--message-format=json",
    ]);
    if !features.is_empty() {
        command.arg("--features").arg(features);
    }
    for (name, _) in std::env::vars_os() {
        let name = name.to_string_lossy();
        if name.starts_with("CARGO_PKG_")
            || name.starts_with("CARGO_MANIFEST_")
            || [
                "CARGO_CRATE_NAME",
                "CARGO_BIN_NAME",
                "CARGO_PRIMARY_PACKAGE",
            ]
            .contains(&&*name)
        {
            command.env_remove(&*name);
        }
    }
    let output = command
        .arg("--manifest-path")
        .arg(&manifest)
        .env("CARGO_TARGET_DIR", target)
        .stderr(std::process::Stdio::inherit())
        .output()
        .map_err(|e| format!("cannot run cargo: {e}"))?;
    let mut report = Report::default();
    let mut errors = Vec::new();
    let mut outside = false;
    let mut checked = HashSet::new();
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let Ok(message) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        let kinds = &message["target"]["kind"];
        if message["reason"] == "compiler-artifact"
            && is_library(kinds)
            && message["profile"]["test"] == false
        {
            checked.insert(message["package_id"].as_str().unwrap_or("").to_string());
        }
        if message["reason"] != "compiler-message" {
            continue;
        }
        let diagnostic = &message["message"];
        let text = diagnostic["message"].as_str().unwrap_or("");
        if diagnostic["level"] == "error" && is_independent(kinds) {
            outside = true;
            continue;
        }
        if diagnostic["level"] == "error" {
            errors.push(diagnostic["rendered"].as_str().unwrap_or(text).to_string());
            continue;
        }
        if !is_library(kinds) {
            continue;
        }
        let Some(span) = diagnostic["spans"]
            .as_array()
            .and_then(|spans| spans.iter().find(|span| span["is_primary"] == true))
        else {
            continue;
        };
        let at = (
            span["file_name"].as_str().unwrap_or("").to_string(),
            span["line_start"].as_u64().unwrap_or(0) as usize,
            span["column_start"].as_u64().unwrap_or(0) as usize,
        );
        match diagnostic["code"]["code"].as_str() {
            Some("unknown_lints") => {
                let id: Option<usize> = text
                    .split('`')
                    .nth(1)
                    .and_then(|name| name.strip_prefix(MARK))
                    .and_then(|id| id.parse().ok());
                report.compiled.extend(id);
            }
            Some("missing_docs") => {
                if text.ends_with("for a module") || text.ends_with("for the crate") {
                    let notes = diagnostic["children"].as_array().into_iter().flatten();
                    for note in notes {
                        let names = note["message"].as_str().unwrap_or("").split(' ');
                        report.modules.extend(
                            names.filter_map(|name| name.strip_prefix(MARK)?.parse::<usize>().ok()),
                        );
                    }
                }
                report.missing.insert(at);
            }
            Some("unreachable_pub") => report.unreachable.push(at),
            _ => {}
        }
    }
    let unchecked = libraries.difference(&checked).count();
    if !errors.is_empty() || unchecked > 0 || (!output.status.success() && !outside) {
        return Err(format!(
            "the doc-visibility check could not compile the library crates in {} ({unchecked} of {} not checked):\n{}",
            copy.display(),
            libraries.len(),
            errors.join("\n")
        ));
    }
    Ok(report)
}
