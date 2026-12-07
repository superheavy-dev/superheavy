//! Keeps what an estimate read from an account for 24 hours, so that a rerun with a commitment,
//! another CSV path, a PDF report or a credit price that serves the same reads computes again
//! without signing in.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use jiff::{SignedDuration, Timestamp};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use superheavy_core::TableRef;
use superheavy_core::selection::Policy;
use superheavy_snowflake::account_usage::{
    Busy, Lookback, Metering, ReadFamily, WarehouseSettings, Workload,
};

use crate::connection::Settings;

/// How long collected inputs are reused.
pub const LIFETIME: SignedDuration = SignedDuration::from_hours(24);

const FORMAT: u32 = 1;

/// What decides whether collected inputs answer a run: the Superheavy version, the connection
/// settings that pick the account and what it shows (account identifier, host, user, role and
/// how it signs in, never a secret) and the days of logs read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Key {
    pub version: String,
    pub account: String,
    pub host: Option<String>,
    pub user: String,
    pub role: String,
    pub authenticator: String,
    pub days: u32,
}

impl Key {
    /// None when the connection names no user, so that two people who sign in to the same
    /// account and role through it never share inputs.
    pub fn new(settings: &Settings, days: u32) -> Option<Key> {
        (!settings.user.is_empty()).then(|| Key {
            version: env!("CARGO_PKG_VERSION").to_string(),
            account: settings.account.clone(),
            host: settings.host.clone(),
            user: settings.user.clone(),
            role: settings.role.clone(),
            authenticator: settings.auth.label().to_string(),
            days,
        })
    }

    fn file_name(&self) -> String {
        let json = serde_json::to_vec(self).expect("a key serializes");
        let digest = Sha256::digest(json);
        let hex: String = digest[..16].iter().map(|b| format!("{b:02x}")).collect();
        format!("{hex}.json")
    }
}

/// Everything an estimate reads from an account, with the uptime replay for the reads its plan
/// served.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Collected {
    pub collected_at: Timestamp,
    pub lookback: Lookback,
    pub region: String,
    pub metering: Metering,
    pub workload: Workload,
    pub families: Vec<ReadFamily>,
    #[serde(with = "pairs")]
    pub table_bytes: BTreeMap<TableRef, u64>,
    #[serde(with = "pairs")]
    pub table_writes: BTreeMap<TableRef, u64>,
    #[serde(with = "pairs")]
    pub policies: BTreeMap<TableRef, Policy>,
    pub warehouses: Vec<WarehouseSettings>,
    pub resized: BTreeSet<String>,
    /// The served hashes the uptime was replayed for.
    pub served: BTreeSet<String>,
    pub busy: Vec<Busy>,
}

#[derive(Serialize, Deserialize)]
struct File {
    format: u32,
    key: Key,
    collected: Collected,
}

/// The directory collected inputs are kept in: `XDG_CACHE_HOME` when set, else the platform's
/// cache directory (`~/Library/Caches` on macOS, `~/.cache` elsewhere), each under
/// `superheavy/estimate`. None on platforms other than Unix, which keep nothing.
pub fn dir(env: impl Fn(&str) -> Option<String>) -> Option<PathBuf> {
    if cfg!(not(unix)) {
        return None;
    }
    let set = |name: &str| {
        env(name)
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .filter(|p| p.is_absolute())
    };
    let base = set("XDG_CACHE_HOME").or_else(|| {
        if cfg!(target_os = "macos") {
            set("HOME").map(|home| home.join("Library").join("Caches"))
        } else {
            set("HOME").map(|home| home.join(".cache"))
        }
    })?;
    Some(base.join("superheavy").join("estimate"))
}

/// The inputs collected for KEY in DIR less than [LIFETIME] before NOW. A missing, unreadable,
/// expired or older-format file reads as none, and so does any file or directory that is a
/// symbolic link, belongs to another user or that others can read or write.
pub fn load(dir: &Path, key: &Key, now: Timestamp) -> Option<Collected> {
    let text = private::read(dir, &key.file_name()).ok()?;
    let file: File = serde_json::from_slice(&text).ok()?;
    let age = now.duration_since(file.collected.collected_at);
    (file.format == FORMAT && &file.key == key && age >= SignedDuration::ZERO && age < LIFETIME)
        .then_some(file.collected)
}

/// Replaces the inputs kept for KEY in DIR. DIR is created, or made, readable only by the user,
/// and a directory that is a symbolic link or belongs to another user is refused.
pub fn save(dir: &Path, key: &Key, collected: &Collected) -> std::io::Result<()> {
    let json = serde_json::to_vec(&File {
        format: FORMAT,
        key: key.clone(),
        collected: collected.clone(),
    })
    .map_err(std::io::Error::other)?;
    private::write(dir, &key.file_name(), &json)
}

#[cfg(unix)]
mod private {
    use std::io::{Error, ErrorKind, Read, Write};
    use std::os::fd::OwnedFd;
    use std::path::Path;

    use rustix::fs::{FileType, Mode, OFlags, fchmod, fstat, open, openat, renameat, unlinkat};
    use rustix::process::geteuid;

    fn owned(fd: &OwnedFd, kind: FileType) -> std::io::Result<u32> {
        let stat = fstat(fd)?;
        if FileType::from_raw_mode(stat.st_mode) != kind || stat.st_uid != geteuid().as_raw() {
            return Err(Error::new(
                ErrorKind::PermissionDenied,
                "not the user's own",
            ));
        }
        Ok(stat.st_mode as u32 & 0o777)
    }

    fn directory(dir: &Path, create: bool) -> std::io::Result<OwnedFd> {
        if create {
            let mut builder = std::fs::DirBuilder::new();
            builder.recursive(true);
            std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
            builder.create(dir)?;
        }
        let fd = open(
            dir,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
        let mode = owned(&fd, FileType::Directory)?;
        if mode & 0o077 != 0 {
            if !create {
                return Err(Error::new(ErrorKind::PermissionDenied, "open to others"));
            }
            fchmod(&fd, Mode::from_raw_mode(0o700))?;
        }
        Ok(fd)
    }

    pub fn read(dir: &Path, name: &str) -> std::io::Result<Vec<u8>> {
        let dir = directory(dir, false)?;
        let fd = openat(
            &dir,
            name,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
        if owned(&fd, FileType::RegularFile)? & 0o077 != 0 {
            return Err(Error::new(ErrorKind::PermissionDenied, "open to others"));
        }
        let mut text = Vec::new();
        std::fs::File::from(fd).read_to_end(&mut text)?;
        Ok(text)
    }

    pub fn write(dir: &Path, name: &str, contents: &[u8]) -> std::io::Result<()> {
        let dir = directory(dir, true)?;
        let temporary = format!(".{name}.{}.{}", std::process::id(), nanos());
        let fd = openat(
            &dir,
            &temporary,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o600),
        )?;
        let written = std::fs::File::from(fd)
            .write_all(contents)
            .and_then(|()| Ok(renameat(&dir, &temporary, &dir, name)?));
        if written.is_err() {
            let _ = unlinkat(&dir, &temporary, rustix::fs::AtFlags::empty());
        }
        written
    }

    fn nanos() -> u128 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos())
    }
}

#[cfg(not(unix))]
mod private {
    use std::path::Path;

    fn unsupported() -> std::io::Error {
        std::io::Error::new(std::io::ErrorKind::Unsupported, "kept only on Unix")
    }

    pub fn read(_: &Path, _: &str) -> std::io::Result<Vec<u8>> {
        Err(unsupported())
    }

    pub fn write(_: &Path, _: &str, _: &[u8]) -> std::io::Result<()> {
        Err(unsupported())
    }
}

/// The line a reused run prints, with the collection time in the local time zone.
pub fn reuse_line(collected_at: Timestamp, now: Timestamp, tz: &jiff::tz::TimeZone) -> String {
    let at = collected_at.to_zoned_datetime(tz.clone()).strftime("%H:%M");
    let minutes = now.duration_since(collected_at).as_mins().max(0);
    let ago = if minutes < 1 {
        "just now".to_string()
    } else if minutes < 60 {
        format!("{minutes} min ago")
    } else {
        format!("{} h ago", minutes / 60)
    };
    format!("Using data collected at {at} ({ago}). Run with --refresh to collect again.")
}

mod pairs {
    use std::collections::BTreeMap;

    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<K: Serialize, V: Serialize, S: Serializer>(
        map: &BTreeMap<K, V>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(map.iter())
    }

    pub fn deserialize<
        'de,
        K: Ord + Deserialize<'de>,
        V: Deserialize<'de>,
        D: Deserializer<'de>,
    >(
        deserializer: D,
    ) -> Result<BTreeMap<K, V>, D::Error> {
        Vec::<(K, V)>::deserialize(deserializer).map(|pairs| pairs.into_iter().collect())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::path::PathBuf;

    use superheavy_core::selection::Family;
    use superheavy_core::{Ident, SourceId};
    use superheavy_snowflake::account_usage::{
        DayCredits, Exclusion, QueryGroup, WarehouseCredits,
    };

    use super::*;
    use crate::connection::Auth;

    fn t(name: &str) -> TableRef {
        TableRef {
            source: SourceId("ORG-ACCT".into()),
            path: ["DB", "S", name].map(|p| Ident(p.into())).to_vec(),
        }
    }

    fn family(id: &str, table: &str, credits: f64, exclusions: Vec<Exclusion>) -> ReadFamily {
        ReadFamily {
            family: Family {
                id: id.into(),
                tables: BTreeSet::from([t(table)]),
                queries: 10,
                credits,
                predicates: Vec::new(),
                unsupported: Vec::new(),
            },
            cloud_services: 0.1,
            exclusions,
        }
    }

    pub(crate) fn sample(collected_at: Timestamp) -> Collected {
        Collected {
            collected_at,
            lookback: Lookback {
                from: "2026-11-01T00:00:00.000Z".into(),
                to: "2026-11-03T00:00:00.000Z".into(),
                days: 2.0,
            },
            region: "AWS_US_EAST_1".into(),
            metering: Metering {
                warehouses: vec![WarehouseCredits {
                    warehouse: "BI_WH".into(),
                    compute: 4.0,
                    attributed_compute: Some(2.6),
                    cloud_services: 0.3,
                }],
                days: vec![DayCredits {
                    day: "2026-11-01".into(),
                    warehouse_compute: 4.0,
                    other_compute: 0.5,
                    cloud_services: 0.3,
                }],
            },
            workload: Workload {
                groups: vec![QueryGroup {
                    role: "ANALYST".into(),
                    user: "u".into(),
                    tool: Some("Tableau".into()),
                    read: true,
                    queries: 100,
                    compute: 2.6,
                    cloud_services: 0.3,
                }],
                attributed_by_warehouse: BTreeMap::from([("BI_WH".into(), 2.6)]),
                warehouse_free_reads: 7,
                tools_visible: true,
            },
            families: vec![
                family("aaa-1", "ORDERS", 1.5, Vec::new()),
                family(
                    "bbb-1",
                    "V_ORDERS",
                    0.3,
                    vec![Exclusion::NotBaseTable("view".into())],
                ),
                family(
                    "ccc-1",
                    "ORDERS",
                    0.2,
                    vec![Exclusion::Construct("rank".into())],
                ),
                family("ddd-1", "PII", 0.1, vec![Exclusion::NoLineage(3)]),
            ],
            table_bytes: BTreeMap::from([(t("ORDERS"), 10_000_000_000), (t("PII"), 1_000_000_000)]),
            table_writes: BTreeMap::from([(t("ORDERS"), 2)]),
            policies: BTreeMap::from([(
                t("PII"),
                Policy::Protected(vec!["masking policy DB.S.MASK".into()]),
            )]),
            warehouses: vec![WarehouseSettings {
                name: "BI_WH".into(),
                auto_suspend_seconds: Some(60),
            }],
            resized: BTreeSet::new(),
            served: BTreeSet::from(["zzz".to_string()]),
            busy: vec![Busy {
                warehouse: "BI_WH".into(),
                cluster: 1,
                served: false,
                start_ms: 0,
                end_ms: 100_000,
                credits_per_hour: 33.1,
                warehouse_type: "STANDARD".into(),
                resized: false,
            }],
        }
    }

    pub(crate) fn settings() -> Settings {
        Settings {
            account: "myorg-prod".into(),
            host: None,
            user: "ANALYST".into(),
            role: "ESTIMATE_ROLE".into(),
            warehouse: "ESTIMATE_WH".into(),
            auth: Auth::KeyPair(PathBuf::from("/keys/rsa_key.p8")),
        }
    }

    fn at(text: &str) -> Timestamp {
        text.parse().unwrap()
    }

    #[cfg(unix)]
    #[test]
    fn inputs_come_back_for_the_same_key_only() {
        let dir = tempfile::tempdir().unwrap();
        let now = at("2026-12-07T02:42:00Z");
        let key = Key::new(&settings(), 30).unwrap();
        save(dir.path(), &key, &sample(now)).unwrap();
        assert_eq!(load(dir.path(), &key, now), Some(sample(now)));

        let other_warehouse = Settings {
            warehouse: "OTHER_WH".into(),
            ..settings()
        };
        assert_eq!(
            load(dir.path(), &Key::new(&other_warehouse, 30).unwrap(), now),
            Some(sample(now)),
            "the warehouse that runs the queries does not change what they read"
        );
        let other_key_file = Settings {
            auth: Auth::KeyPair(PathBuf::from("/elsewhere/rsa_key.p8")),
            ..settings()
        };
        assert_eq!(
            load(dir.path(), &Key::new(&other_key_file, 30).unwrap(), now),
            Some(sample(now))
        );

        let changed = [
            (
                "account",
                Key::new(
                    &Settings {
                        account: "myorg-dev".into(),
                        ..settings()
                    },
                    30,
                )
                .unwrap(),
            ),
            (
                "host",
                Key::new(
                    &Settings {
                        host: Some("myorg-prod.privatelink.snowflakecomputing.com".into()),
                        ..settings()
                    },
                    30,
                )
                .unwrap(),
            ),
            (
                "user",
                Key::new(
                    &Settings {
                        user: "OTHER".into(),
                        ..settings()
                    },
                    30,
                )
                .unwrap(),
            ),
            (
                "role",
                Key::new(
                    &Settings {
                        role: "SYSADMIN".into(),
                        ..settings()
                    },
                    30,
                )
                .unwrap(),
            ),
            (
                "authenticator",
                Key::new(
                    &Settings {
                        auth: Auth::Browser,
                        ..settings()
                    },
                    30,
                )
                .unwrap(),
            ),
            ("days", Key::new(&settings(), 14).unwrap()),
            (
                "version",
                Key {
                    version: "0.0.1".into(),
                    ..Key::new(&settings(), 30).unwrap()
                },
            ),
        ];
        for (field, key) in changed {
            assert_eq!(load(dir.path(), &key, now), None, "{field} changed");
        }
    }

    #[cfg(unix)]
    #[test]
    fn inputs_expire_after_24_hours() {
        let dir = tempfile::tempdir().unwrap();
        let key = Key::new(&settings(), 30).unwrap();
        let collected = at("2026-12-06T02:42:00Z");
        save(dir.path(), &key, &sample(collected)).unwrap();
        assert!(load(dir.path(), &key, at("2026-12-07T02:41:59Z")).is_some());
        assert!(load(dir.path(), &key, at("2026-12-07T02:42:00Z")).is_none());
        assert!(load(dir.path(), &key, at("2026-12-06T02:41:59Z")).is_none());
    }

    #[cfg(unix)]
    #[test]
    fn a_corrupt_or_older_file_reads_as_none() {
        let dir = tempfile::tempdir().unwrap();
        let key = Key::new(&settings(), 30).unwrap();
        let now = at("2026-12-07T02:42:00Z");
        let path = dir.path().join(key.file_name());

        std::fs::write(&path, b"{\"format\":1,\"key\":").unwrap();
        assert_eq!(load(dir.path(), &key, now), None);

        save(dir.path(), &key, &sample(now)).unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.starts_with("{\"format\":1,"), "{text}");
        std::fs::write(&path, text.replacen("{\"format\":1,", "{\"format\":0,", 1)).unwrap();
        assert_eq!(load(dir.path(), &key, now), None);
    }

    #[cfg(unix)]
    #[test]
    fn only_the_user_can_read_the_inputs() {
        use std::os::unix::fs::PermissionsExt;
        let home = tempfile::tempdir().unwrap();
        let dir = home.path().join("superheavy").join("estimate");
        let key = Key::new(&settings(), 30).unwrap();
        save(&dir, &key, &sample(at("2026-12-07T02:42:00Z"))).unwrap();
        save(&dir, &key, &sample(at("2026-12-07T03:42:00Z"))).unwrap();
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&dir.join(key.file_name())), 0o600);
        assert_eq!(mode(&dir), 0o700);
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn an_existing_directory_open_to_others_is_made_private_before_use() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("estimate");
        std::fs::create_dir(&dir).unwrap();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        let key = Key::new(&settings(), 30).unwrap();
        let now = at("2026-12-07T02:42:00Z");
        save(&dir, &key, &sample(now)).unwrap();
        let mode = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);
        assert!(load(&dir, &key, now).is_some());

        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            load(&dir, &key, now),
            None,
            "a directory open to others is not read"
        );
    }

    #[cfg(unix)]
    #[test]
    fn symbolic_links_and_files_open_to_others_are_refused() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let real = root.path().join("real");
        let key = Key::new(&settings(), 30).unwrap();
        let now = at("2026-12-07T02:42:00Z");
        save(&real, &key, &sample(now)).unwrap();

        let linked_dir = root.path().join("linked");
        std::os::unix::fs::symlink(&real, &linked_dir).unwrap();
        assert_eq!(load(&linked_dir, &key, now), None);
        assert!(save(&linked_dir, &key, &sample(now)).is_err());

        let file = real.join(key.file_name());
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert_eq!(load(&real, &key, now), None);

        std::fs::rename(&file, real.join("elsewhere.json")).unwrap();
        std::fs::set_permissions(
            real.join("elsewhere.json"),
            std::fs::Permissions::from_mode(0o600),
        )
        .unwrap();
        std::os::unix::fs::symlink(real.join("elsewhere.json"), &file).unwrap();
        assert_eq!(load(&real, &key, now), None);

        save(&real, &key, &sample(now)).unwrap();
        assert!(!std::fs::symlink_metadata(&file).unwrap().is_symlink());
        assert!(load(&real, &key, now).is_some());
    }

    #[cfg(unix)]
    #[test]
    fn the_file_holds_no_secret_or_statement() {
        let dir = tempfile::tempdir().unwrap();
        let settings = Settings {
            auth: Auth::ProgrammaticAccessToken("pat-secret-value".into()),
            ..settings()
        };
        let key = Key::new(&settings, 30).unwrap();
        save(dir.path(), &key, &sample(at("2026-12-07T02:42:00Z"))).unwrap();
        let text = std::fs::read_to_string(dir.path().join(key.file_name())).unwrap();
        assert!(!text.contains("pat-secret-value"));
        assert!(!text.to_ascii_lowercase().contains("select"));
        assert!(text.contains("\"authenticator\":\"programmatic_access_token\""));
    }

    #[cfg(not(unix))]
    #[test]
    fn nothing_is_kept_off_unix() {
        let dir = tempfile::tempdir().unwrap();
        let key = Key::new(&settings(), 30).unwrap();
        let now = at("2026-12-07T02:42:00Z");
        assert!(save(dir.path(), &key, &sample(now)).is_err());
        assert_eq!(load(dir.path(), &key, now), None);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }

    #[test]
    fn the_cache_lives_in_the_user_cache_directory_on_unix_only() {
        let env = |vars: &'static [(&'static str, &'static str)]| {
            move |name: &str| {
                vars.iter()
                    .find(|(k, _)| *k == name)
                    .map(|(_, v)| v.to_string())
            }
        };
        let unix = |path: &str| cfg!(unix).then(|| PathBuf::from(path));
        assert_eq!(
            dir(env(&[("XDG_CACHE_HOME", "/xdg"), ("HOME", "/home/u")])),
            unix("/xdg/superheavy/estimate")
        );
        let platform = if cfg!(target_os = "macos") {
            unix("/home/u/Library/Caches/superheavy/estimate")
        } else {
            unix("/home/u/.cache/superheavy/estimate")
        };
        assert_eq!(
            dir(env(&[("XDG_CACHE_HOME", "relative"), ("HOME", "/home/u")])),
            platform
        );
        assert_eq!(
            dir(env(&[("LOCALAPPDATA", "C:\\Users\\u\\AppData\\Local")])),
            None
        );
        assert_eq!(dir(env(&[])), None);
    }

    #[test]
    fn the_reuse_line_says_when_the_inputs_were_read() {
        let tz = jiff::tz::TimeZone::UTC;
        let collected = at("2026-12-07T11:42:00Z");
        assert_eq!(
            reuse_line(collected, at("2026-12-07T13:50:00Z"), &tz),
            "Using data collected at 11:42 (2 h ago). Run with --refresh to collect again."
        );
        assert_eq!(
            reuse_line(collected, at("2026-12-07T12:07:30Z"), &tz),
            "Using data collected at 11:42 (25 min ago). Run with --refresh to collect again."
        );
        assert_eq!(
            reuse_line(collected, at("2026-12-07T11:42:20Z"), &tz),
            "Using data collected at 11:42 (just now). Run with --refresh to collect again."
        );
    }
}
