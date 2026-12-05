use std::collections::BTreeSet;
use std::sync::OnceLock;

/// Flag names that may be sent, without values.
pub const FLAGS: [&str; 14] = [
    "connection",
    "credit_price",
    "days",
    "commitment",
    "commitment_end",
    "out",
    "json",
    "yes",
    "show_sql",
    "include",
    "exclude",
    "plan",
    "revision",
    "root",
];

pub(crate) const FUNCTIONS: &[&str] = &[
    "ABS",
    "ACOS",
    "ADD_MONTHS",
    "ANY_VALUE",
    "APPROX_COUNT_DISTINCT",
    "APPROX_PERCENTILE",
    "APPROX_TOP_K",
    "ARRAYAGG",
    "ARRAY_AGG",
    "ARRAY_APPEND",
    "ARRAY_CAT",
    "ARRAY_COMPACT",
    "ARRAY_CONSTRUCT",
    "ARRAY_CONTAINS",
    "ARRAY_DISTINCT",
    "ARRAY_INTERSECTION",
    "ARRAY_SIZE",
    "ARRAY_SLICE",
    "ARRAY_TO_STRING",
    "ARRAY_UNIQUE_AGG",
    "AS_VARCHAR",
    "ASCII",
    "ASIN",
    "ATAN",
    "ATAN2",
    "AVG",
    "BASE64_DECODE_STRING",
    "BASE64_ENCODE",
    "BITAND",
    "BITOR",
    "BITXOR",
    "BOOLAND_AGG",
    "BOOLOR_AGG",
    "CAST",
    "CBRT",
    "CEIL",
    "CEILING",
    "CHARINDEX",
    "CHR",
    "COALESCE",
    "COLLATE",
    "CONCAT",
    "CONCAT_WS",
    "CONDITIONAL_TRUE_EVENT",
    "CONTAINS",
    "CONVERT_TIMEZONE",
    "CORR",
    "COS",
    "COUNT",
    "COUNT_IF",
    "COVAR_POP",
    "COVAR_SAMP",
    "CUME_DIST",
    "CURRENT_DATE",
    "CURRENT_ROLE",
    "CURRENT_TIMESTAMP",
    "CURRENT_USER",
    "DATEADD",
    "DATEDIFF",
    "DATE_FROM_PARTS",
    "DATE_PART",
    "DATE_TRUNC",
    "DAY",
    "DAYNAME",
    "DAYOFMONTH",
    "DAYOFWEEK",
    "DAYOFWEEKISO",
    "DAYOFYEAR",
    "DECODE",
    "DEGREES",
    "DENSE_RANK",
    "DIV0",
    "DIV0NULL",
    "EDITDISTANCE",
    "ENDSWITH",
    "EQUAL_NULL",
    "EXP",
    "EXTRACT",
    "FIRST_VALUE",
    "FLATTEN",
    "FLOOR",
    "GENERATOR",
    "GET",
    "GET_PATH",
    "GREATEST",
    "HASH",
    "HASH_AGG",
    "HAVERSINE",
    "HLL",
    "HOUR",
    "IFF",
    "IFNULL",
    "ILIKE",
    "INITCAP",
    "INSERT",
    "IS_NULL_VALUE",
    "LAG",
    "LAST_DAY",
    "LAST_VALUE",
    "LEAD",
    "LEAST",
    "LEFT",
    "LENGTH",
    "LEN",
    "LISTAGG",
    "LN",
    "LOG",
    "LOWER",
    "LPAD",
    "LTRIM",
    "MAX",
    "MAX_BY",
    "MD5",
    "MEDIAN",
    "MIN",
    "MIN_BY",
    "MINUTE",
    "MOD",
    "MODE",
    "MONTH",
    "MONTHNAME",
    "MONTHS_BETWEEN",
    "NEXT_DAY",
    "NTH_VALUE",
    "NTILE",
    "NULLIF",
    "NULLIFZERO",
    "NVL",
    "NVL2",
    "OBJECT_AGG",
    "OBJECT_CONSTRUCT",
    "OBJECT_KEYS",
    "PARSE_JSON",
    "PERCENTILE_CONT",
    "PERCENTILE_DISC",
    "PERCENT_RANK",
    "PI",
    "POSITION",
    "POW",
    "POWER",
    "PREVIOUS_DAY",
    "QUARTER",
    "RADIANS",
    "RANDOM",
    "RANK",
    "RATIO_TO_REPORT",
    "REGEXP",
    "REGEXP_COUNT",
    "REGEXP_INSTR",
    "REGEXP_LIKE",
    "REGEXP_REPLACE",
    "REGEXP_SUBSTR",
    "REPEAT",
    "REPLACE",
    "REVERSE",
    "RIGHT",
    "RLIKE",
    "ROUND",
    "ROW_NUMBER",
    "RPAD",
    "RTRIM",
    "SECOND",
    "SEQ4",
    "SEQ8",
    "SHA1",
    "SHA2",
    "SIGN",
    "SIN",
    "SPLIT",
    "SPLIT_PART",
    "SQRT",
    "SQUARE",
    "STARTSWITH",
    "STDDEV",
    "STDDEV_POP",
    "STDDEV_SAMP",
    "STRTOK",
    "STRTOK_TO_ARRAY",
    "ST_AREA",
    "ST_ASTEXT",
    "ST_CONTAINS",
    "ST_DISTANCE",
    "ST_GEOGFROMTEXT",
    "ST_INTERSECTS",
    "ST_MAKEPOINT",
    "ST_POINT",
    "ST_X",
    "ST_Y",
    "SUBSTR",
    "SUBSTRING",
    "SUM",
    "SYSDATE",
    "TAN",
    "TIMEADD",
    "TIMEDIFF",
    "TIMESTAMPADD",
    "TIMESTAMPDIFF",
    "TIMESTAMP_FROM_PARTS",
    "TIME_SLICE",
    "TO_ARRAY",
    "TO_BOOLEAN",
    "TO_CHAR",
    "TO_DATE",
    "TO_DECIMAL",
    "TO_DOUBLE",
    "TO_JSON",
    "TO_NUMBER",
    "TO_NUMERIC",
    "TO_OBJECT",
    "TO_TIME",
    "TO_TIMESTAMP",
    "TO_TIMESTAMP_LTZ",
    "TO_TIMESTAMP_NTZ",
    "TO_TIMESTAMP_TZ",
    "TO_VARCHAR",
    "TO_VARIANT",
    "TRANSLATE",
    "TRIM",
    "TRUNC",
    "TRUNCATE",
    "TRY_CAST",
    "TRY_PARSE_JSON",
    "TRY_TO_BOOLEAN",
    "TRY_TO_DATE",
    "TRY_TO_DECIMAL",
    "TRY_TO_DOUBLE",
    "TRY_TO_NUMBER",
    "TRY_TO_NUMERIC",
    "TRY_TO_TIMESTAMP",
    "TYPEOF",
    "UNIFORM",
    "UPPER",
    "UUID_STRING",
    "VARIANCE",
    "VARIANCE_POP",
    "VAR_POP",
    "VAR_SAMP",
    "WEEK",
    "WEEKISO",
    "WEEKOFYEAR",
    "WIDTH_BUCKET",
    "YEAR",
    "YEAROFWEEK",
    "ZEROIFNULL",
];

pub(crate) const TYPES: &[&str] = &[
    "ARRAY",
    "BINARY",
    "BOOLEAN",
    "DATE",
    "DECIMAL",
    "DOUBLE",
    "FILE",
    "FLOAT",
    "GEOGRAPHY",
    "GEOMETRY",
    "INTEGER",
    "MAP",
    "NUMBER",
    "OBJECT",
    "REAL",
    "STRING",
    "TEXT",
    "TIME",
    "TIMESTAMP",
    "TIMESTAMP_LTZ",
    "TIMESTAMP_NTZ",
    "TIMESTAMP_TZ",
    "VARBINARY",
    "VARCHAR",
    "VARIANT",
    "VECTOR",
];

/// The constructs the allowlist check names, other than functions.
pub(crate) const KINDS: &[&str] = &[
    "Anti join",
    "ArrayJoin join",
    "AsOf join",
    "COLLATE",
    "CrossApply join",
    "DISTINCT ON",
    "Derived in FROM",
    "FETCH",
    "Function in FROM",
    "GROUP BY ALL",
    "GROUP BY modifier",
    "InnerArrayJoin join",
    "JsonTable in FROM",
    "LATERAL",
    "LIKE ANY or ESCAPE",
    "LeftAnti join",
    "LeftArrayJoin join",
    "LeftSemi join",
    "MatchRecognize in FROM",
    "ORDER BY ALL or INTERPOLATE",
    "OpenJsonTable in FROM",
    "OuterApply join",
    "Pivot in FROM",
    "QUALIFY",
    "RightAnti join",
    "RightSemi join",
    "SELECT INTO",
    "SemanticView in FROM",
    "Semi join",
    "StraightJoin join",
    "TOP",
    "Table in FROM",
    "TableFunction in FROM",
    "UNNEST in FROM",
    "Unpivot in FROM",
    "UnpivotExpr in FROM",
    "VALUES list",
    "XmlTable in FROM",
    "aggregate clause",
    "cast",
    "dialect clause",
    "division",
    "function argument kind",
    "function parameters",
    "literal kind",
    "locking or FOR clause",
    "operator",
    "pipe operator",
    "query settings",
    "recursive CTE",
    "sampling",
    "select item kind",
    "select modifier",
    "semi-structured access",
    "set operation other than UNION ALL",
    "statement other than a single query",
    "statement the parser does not read",
    "table function",
    "table modifier",
    "time travel",
    "typed literal other than DATE",
    "unary operator",
    "value table",
    "wildcard modifier",
    "window function",
];

/// Snowflake regions, as CURRENT_REGION() names them in lower case.
pub(crate) const REGIONS: &[&str] = &[
    "aws_af_south_1",
    "aws_ap_northeast_1",
    "aws_ap_northeast_2",
    "aws_ap_northeast_3",
    "aws_ap_south_1",
    "aws_ap_southeast_1",
    "aws_ap_southeast_2",
    "aws_ap_southeast_3",
    "aws_ap_southeast_5",
    "aws_ap_southeast_6",
    "aws_ap_southeast_7",
    "aws_ca_central_1",
    "aws_cn_northwest_1",
    "aws_eu_central_1",
    "aws_eu_central_2",
    "aws_eu_north_1",
    "aws_eu_west_1",
    "aws_eu_west_2",
    "aws_eu_west_3",
    "aws_me_central_1",
    "aws_sa_east_1",
    "aws_us_east_1",
    "aws_us_east_2",
    "aws_us_gov_east_1",
    "aws_us_gov_west_1",
    "aws_us_west_2",
    "azure_australiaeast",
    "azure_canadacentral",
    "azure_centralindia",
    "azure_centralus",
    "azure_eastasia",
    "azure_eastus",
    "azure_eastus2",
    "azure_japaneast",
    "azure_koreacentral",
    "azure_mexicocentral",
    "azure_northeurope",
    "azure_southcentralus",
    "azure_southeastasia",
    "azure_swedencentral",
    "azure_switzerlandnorth",
    "azure_uaenorth",
    "azure_uksouth",
    "azure_usgovvirginia",
    "azure_westeurope",
    "azure_westus2",
    "gcp_australia_southeast2",
    "gcp_europe_west2",
    "gcp_europe_west3",
    "gcp_europe_west4",
    "gcp_me_central2",
    "gcp_us_central1",
    "gcp_us_east4",
];

/// std::io::ErrorKind names in snake case.
pub(crate) const IO_KINDS: &[&str] = &[
    "not_found",
    "permission_denied",
    "connection_refused",
    "connection_reset",
    "host_unreachable",
    "network_unreachable",
    "connection_aborted",
    "not_connected",
    "addr_in_use",
    "addr_not_available",
    "network_down",
    "broken_pipe",
    "already_exists",
    "would_block",
    "not_a_directory",
    "is_a_directory",
    "directory_not_empty",
    "read_only_filesystem",
    "stale_network_file_handle",
    "invalid_input",
    "invalid_data",
    "timed_out",
    "write_zero",
    "storage_full",
    "not_seekable",
    "quota_exceeded",
    "file_too_large",
    "resource_busy",
    "executable_file_busy",
    "deadlock",
    "crosses_devices",
    "too_many_links",
    "invalid_filename",
    "argument_list_too_long",
    "interrupted",
    "unsupported",
    "unexpected_eof",
    "out_of_memory",
    "in_progress",
];

pub(crate) const OBJECT_KINDS: &[&str] = &[
    "dynamic table",
    "event table",
    "external table",
    "hybrid table",
    "iceberg table",
    "interactive table",
    "materialized view",
    "secure view",
    "stream",
    "temporary table",
    "transient table",
    "view",
];

pub(crate) fn label(name: &str) -> String {
    name.trim().to_ascii_lowercase().replace([' ', '-'], "_")
}

/// The construct as sent: a construct kind or a built-in function name from a fixed list. Every
/// other function name, such as a user-defined function, becomes `function other`, and any other
/// construct `other`.
pub fn construct(construct: &str) -> String {
    if KINDS.contains(&construct) {
        return construct.to_string();
    }
    let Some(name) = construct.strip_prefix("function ") else {
        return "other".into();
    };
    let name = name.trim().to_ascii_uppercase();
    if FUNCTIONS.contains(&name.as_str()) {
        format!("function {name}")
    } else {
        "function other".into()
    }
}

/// The Snowflake column type as sent: its base name from a fixed list, or `other`.
pub fn source_type(source_type: &str) -> String {
    let base: String = source_type
        .trim()
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
        .collect::<String>()
        .to_ascii_uppercase();
    if TYPES.contains(&base.as_str()) {
        label(&base)
    } else {
        "other".into()
    }
}

/// The Snowflake object kind as sent, from a fixed list, or `other`.
pub fn object_kind(kind: &str) -> String {
    let kind = kind.trim().to_ascii_lowercase().replace('_', " ");
    if OBJECT_KINDS.contains(&kind.as_str()) {
        label(&kind)
    } else {
        "other".into()
    }
}

/// The cloud and the region of a CURRENT_REGION() value such as `AWS_US_EAST_1` or
/// `PUBLIC.AWS_US_EAST_1`. A region not in a fixed list is `other`, with its cloud.
pub fn region(current_region: &str) -> (String, String) {
    let region = current_region
        .rsplit('.')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let cloud = ["aws", "azure", "gcp"].into_iter().find(|cloud| {
        region
            .strip_prefix(cloud)
            .is_some_and(|rest| rest.starts_with('_'))
    });
    match cloud {
        Some(cloud) if REGIONS.contains(&region.as_str()) => (cloud.into(), region),
        Some(cloud) => (cloud.into(), "other".into()),
        None => ("other".into(), "other".into()),
    }
}

/// Why a front door sent a statement to Snowflake, for the reasons that carry no detail or whose
/// detail is never sent.
const FALLBACK_CLASSES: &[&str] = &[
    "bypass",
    "class_database",
    "class_database_scope",
    "columns_incomplete",
    "context_mismatch",
    "describe_lost",
    "encode_error",
    "engine_error",
    "limit_reached",
    "mirror_changed",
    "mirror_columns",
    "mirror_unreadable",
    "no_common_instant",
    "policy_live",
    "policy_row_access",
    "policy_unknown",
    "result_format_unknown",
    "role_probe",
    "role_probe_lost",
    "session_parameter",
    "session_parameter_unknown",
    "session_parameters",
    "session_parameters_lost",
    "snowflake_refused",
    "snowflake_unreadable",
    "source_clock_unknown",
    "stale",
    "state_changed",
    "type_mismatch",
    "unmirrored",
    "write_fence",
];

/// What in a driver's request, rather than in its SQL, keeps a statement off the mirror.
pub(crate) const REQUEST_OPTIONS: &[&str] = &[
    "async_exec",
    "bind_var",
    "describe_only",
    "statement_parameters",
];

const SESSION_BLOCKS: &[&str] = &[
    "autocommit",
    "context_unknown",
    "parameters_unknown",
    "pinned",
    "request_options",
    "result_cache_off",
    "statement_pending",
    "transaction",
    "unconfirmed",
];

/// The translator's refusals that name no part of the statement.
const UNSUPPORTED: &[&str] = &[
    "* over a USING join",
    "* without FROM",
    "AT or BEFORE",
    "CASE",
    "CAST FORMAT",
    "COLLATE",
    "CTE body that names its own CTE",
    "CTE modifier",
    "CTE name defined twice",
    "DISTINCT ON",
    "EXCLUDE form",
    "EXCLUDE of a missing column",
    "FETCH form",
    "FLOAT key in a grouping set",
    "FLOAT key in a window frame ORDER BY",
    "FLOAT sort key over a set operation",
    "GLOBAL IN",
    "GROUP BY modifier",
    "GROUPS frame",
    "HAVING",
    "IDENTIFIER()",
    "ILIKE",
    "ILIKE ANY",
    "IN subquery arity",
    "IN target",
    "IS TRUE",
    "LATERAL",
    "LIKE",
    "LIKE ANY",
    "LIMIT BY",
    "LIMIT expression",
    "LIMIT form",
    "OFFSET",
    "ON",
    "ORDER BY USING",
    "ORDER BY form",
    "ORDER BY over a set operation by expression",
    "PIVOT",
    "QUALIFY",
    "SAFE_CAST",
    "SAMPLE",
    "SELECT clause",
    "TOP form",
    "TOP in a set operation",
    "TOP with LIMIT",
    "USING column not on both sides",
    "USING form",
    "USING over different column types",
    "WHERE",
    "WITH FILL",
    "WITH RECURSIVE",
    "a value guard in a window key",
    "ambiguous column",
    "collation",
    "column alias list",
    "column names that differ only in case",
    "empty projection",
    "expression",
    "join constraint",
    "join kind",
    "literal",
    "multiple aliases",
    "name is both a column and an alias",
    "named window",
    "nested division",
    "numeric literal over 38 digits",
    "object not mirrored",
    "op",
    "position out of range",
    "qualified wildcard",
    "query body",
    "query clause",
    "row limit",
    "scalar subquery arity",
    "scalar subquery that may return several rows",
    "secure view",
    "semi-structured path",
    "set operation",
    "set operation arity",
    "set operation over different column types",
    "signed number as a position",
    "statement",
    "string escape",
    "table function or other FROM item",
    "table modifier",
    "type",
    "typed literal",
    "unresolved column",
    "unresolved object",
    "view column list",
    "view nesting",
    "view text",
    "wildcard option",
    "window frame offset",
    "window frame without ORDER BY",
    "window that picks among ties",
];

/// The translator's construct families, the part of a construct before its first `:` or `(`.
const CONSTRUCT_FAMILIES: &[&str] = &[
    "cast",
    "collation",
    "distinct",
    "from",
    "group",
    "join",
    "literal",
    "name",
    "op",
    "qualify",
    "set",
    "sort",
    "try_cast",
    "type",
    "window frame",
];

/// The translator's `clause:` constructs.
pub(crate) const CLAUSES: &[&str] = &[
    "*",
    "* EXCLUDE",
    "* RENAME",
    "DISTINCT",
    "FETCH",
    "GROUP BY ALL",
    "HAVING",
    "LIMIT",
    "LIMIT in subquery",
    "QUALIFY",
    "WHERE",
];

/// Every fallback key that may be sent; nothing else ever is.
pub(crate) fn fallback_keys() -> &'static BTreeSet<String> {
    static KEYS: OnceLock<BTreeSet<String>> = OnceLock::new();
    KEYS.get_or_init(|| {
        let mut keys: BTreeSet<String> = ["udf", "parse_error", "other", "policy:column"]
            .into_iter()
            .chain(FALLBACK_CLASSES.iter().copied())
            .chain(REQUEST_OPTIONS.iter().copied())
            .map(str::to_string)
            .collect();
        keys.extend(
            SESSION_BLOCKS
                .iter()
                .chain(&["other"])
                .map(|b| format!("session:{b}")),
        );
        keys.extend(UNSUPPORTED.iter().map(|u| format!("unsupported:{u}")));
        for class in ["unsupported", "not_allowlisted"] {
            keys.insert(format!("{class}:other"));
            keys.insert(format!("{class}:clause:other"));
            keys.extend(FUNCTIONS.iter().map(|f| format!("{class}:fn:{f}")));
            keys.extend(CLAUSES.iter().map(|c| format!("{class}:clause:{c}")));
            keys.extend(CONSTRUCT_FAMILIES.iter().map(|f| format!("{class}:{f}")));
        }
        keys
    })
}

/// The key FALLBACK is counted under: one of [fallback_keys], so never a string that came from
/// the statement.
fn known(key: &str) -> &'static str {
    let keys = fallback_keys();
    keys.get(key)
        .or_else(|| keys.get("other"))
        .map(String::as_str)
        .expect("other is a key")
}

/// The position of REASON's key in [fallback_keys].
pub(crate) fn fallback_index(reason: &str) -> usize {
    static SORTED: OnceLock<Vec<&'static str>> = OnceLock::new();
    let sorted = SORTED.get_or_init(|| fallback_keys().iter().map(String::as_str).collect());
    sorted
        .binary_search(&fallback(reason))
        .expect("fallback gives a key")
}

/// The built-in function a `fn:` or `function:` detail names, or `udf` for any other name.
fn function_key(class: &str, detail: &str) -> &'static str {
    let name: String = detail
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
        .collect();
    let ends = detail[name.len()..]
        .chars()
        .next()
        .is_none_or(|c| matches!(c, '(' | '[' | ' '));
    let name = name.to_ascii_uppercase();
    if ends && FUNCTIONS.contains(&name.as_str()) {
        known(&format!("{class}:fn:{name}"))
    } else {
        known("udf")
    }
}

/// The key of a translator construct such as `fn:FLOOR(NUMBER)` or `clause:QUALIFY`, refused as
/// CLASS.
fn construct_key(class: &str, construct: &str) -> Option<&'static str> {
    if let Some(name) = construct
        .strip_prefix("fn:")
        .or_else(|| construct.strip_prefix("function:"))
    {
        return Some(function_key(class, name));
    }
    if let Some(clause) = construct.strip_prefix("clause:") {
        let key = if CLAUSES.contains(&clause) {
            format!("{class}:clause:{clause}")
        } else {
            format!("{class}:clause:other")
        };
        return Some(known(&key));
    }
    let family = construct.split([':', '(']).next().unwrap_or_default();
    (family.len() < construct.len() && CONSTRUCT_FAMILIES.contains(&family))
        .then(|| known(&format!("{class}:{family}")))
}

/// The key a front door counts a fallback REASON under, such as `not_allowlisted:fn:FLOOR`,
/// `unsupported:clause:QUALIFY`, `bind_var` or `session:transaction`. The key is always one of a
/// fixed list compiled into the binary: a name that is not on it, such as a user-defined
/// function, a table or a column, becomes `udf` or `other`, and an unparsable statement
/// `parse_error`.
pub fn fallback(reason: &str) -> &'static str {
    let (class, detail) = reason.split_once(':').unwrap_or((reason, ""));
    match class {
        "unsupported" => match detail {
            "parse" => known("parse_error"),
            "bind variable" => known("bind_var"),
            _ if UNSUPPORTED.contains(&detail) => known(&format!("unsupported:{detail}")),
            _ => construct_key("unsupported", detail).unwrap_or_else(|| {
                let kind = UNSUPPORTED
                    .iter()
                    .filter(|u| {
                        detail
                            .strip_prefix(**u)
                            .is_some_and(|rest| rest.starts_with([':', ' ']))
                    })
                    .max_by_key(|u| u.len());
                match kind {
                    Some(kind) => known(&format!("unsupported:{kind}")),
                    None => known("unsupported:other"),
                }
            }),
        },
        "not-allowlisted" => construct_key("not_allowlisted", detail)
            .unwrap_or_else(|| known("not_allowlisted:other")),
        "policy" if detail.starts_with("column") => known("policy:column"),
        "session" if SESSION_BLOCKS.contains(&detail) => known(&format!("session:{detail}")),
        "session" => known("session:other"),
        _ if detail.is_empty() && REQUEST_OPTIONS.contains(&class) => known(class),
        _ if FALLBACK_CLASSES.contains(&class) => known(class),
        _ => known("other"),
    }
}
