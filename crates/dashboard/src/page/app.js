"use strict";

const REFRESH_MS = 5000;

const OUTSIDE_ALLOWLIST = "The statement uses SQL outside the allowlist.";
const POLICY = "A policy keeps the column or table on Snowflake, or its state is unknown.";
const SESSION_PARAMETER =
  "A session parameter has a value the copy does not reproduce, or a value Superheavy has not seen Snowflake report.";
const REQUEST_OPTION = "The client asked only for a description, or for asynchronous execution.";

const MEANINGS = {
  not_copied: "A table the statement reads is not in the copy.",
  stale: "A copy is older than the table's tolerance.",
  no_common_instant: "The tables the statement reads have no copies equal to Snowflake at one instant.",
  write_fence: "A write through Superheavy touched the table after its copy.",
  udf: "The statement calls a user-defined function.",
  parse_error: "The statement does not parse.",
  "policy:column": POLICY,
  policy_row_access: POLICY,
  policy_live: POLICY,
  policy_unknown: POLICY,
  "session:transaction": "The session has an open transaction.",
  session_parameter: SESSION_PARAMETER,
  session_parameter_unknown: SESSION_PARAMETER,
  describe_only: REQUEST_OPTION,
  async_exec: REQUEST_OPTION,
  snowflake_refused: "Snowflake rejected the statement's describe-only check.",
  source_clock_unknown: "Snowflake's current time is not bounded, as after a host suspend.",
  copy_unreadable: "Superheavy could not read the copy's store.",
  bypass: "The bypass is on.",
};

const MEANING_PREFIXES = [
  ["not_allowlisted:", OUTSIDE_ALLOWLIST],
  ["unsupported:", OUTSIDE_ALLOWLIST],
];

let last = null;
let lastAt = 0;
let tablesAuto = null;
let tablesChoice = null;

function byId(id) {
  return document.getElementById(id);
}

function text(id, value) {
  byId(id).textContent = value;
}

function element(tag, className, value) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (value !== undefined) node.textContent = value;
  return node;
}

function meaning(reason) {
  if (Object.hasOwn(MEANINGS, reason)) return MEANINGS[reason];
  for (const [prefix, line] of MEANING_PREFIXES) {
    if (reason.startsWith(prefix)) return line;
  }
  return "";
}

function number(value) {
  return value === null || value === undefined ? "-" : Number(value).toLocaleString("en-US");
}

function dollars(value) {
  const rounded = Math.round(value);
  return (rounded < 0 ? "-$" : "$") + Math.abs(rounded).toLocaleString("en-US");
}

function range(low, high) {
  return dollars(low) === dollars(high) ? dollars(low) : dollars(low) + "\u2013" + dollars(high);
}

function percent(part, whole) {
  return whole > 0 ? Math.round((100 * part) / whole) + "%" : "-";
}

function duration(seconds) {
  const days = Math.floor(seconds / 86400);
  const hours = Math.floor((seconds % 86400) / 3600);
  const minutes = Math.floor((seconds % 3600) / 60);
  if (days > 0) return days + " d " + hours + " h";
  if (hours > 0) return hours + " h " + minutes + " min";
  return minutes + " min";
}

function age(seconds) {
  if (seconds < 60) return seconds + " s";
  if (seconds < 3600) return Math.floor(seconds / 60) + " min";
  if (seconds < 86400) return Math.floor(seconds / 3600) + " h";
  return Math.floor(seconds / 86400) + " d";
}

function atMost(seconds) {
  if (seconds < 60) return seconds + " s";
  if (seconds < 3600) return Math.ceil(seconds / 60) + " min";
  if (seconds < 86400) return Math.ceil(seconds / 3600) + " h";
  return Math.ceil(seconds / 86400) + " d";
}

function secondsSince(instant, now) {
  const at = instant ? Date.parse(instant) : NaN;
  return Number.isNaN(at) ? null : Math.max(0, Math.round((now - at) / 1000));
}

function ago(instant, now) {
  const seconds = secondsSince(instant, now);
  return seconds === null ? "" : age(seconds) + " ago";
}

function tableState(table, now) {
  switch (table.state) {
    case "confirmed":
      return ["current", "current"];
    case "changed": {
      const since = ago(table.changed_at, now);
      return ["changed", since ? "changed in Snowflake " + since + ", recopy pending" : "changed in Snowflake, recopy pending"];
    }
    case "copying":
      return ["copying", "copying"];
    case "not_copied":
      return ["pending", "not copied yet"];
    default:
      return ["pending", String(table.state)];
  }
}

function tableName(name) {
  const node = element("span", "table-name");
  const dot = name.lastIndexOf(".");
  if (dot > 0) node.append(element("span", "qualifier", name.slice(0, dot + 1)));
  node.append(element("span", "", name.slice(dot + 1)));
  return node;
}

function confirmedAge(table, now) {
  const node = element("span", "confirmed-age");
  node.append(element("span", "age-label", "Last confirmed "), element("span", "", ago(table.confirmed_at, now) || "—"));
  return node;
}

function tableRow(table, now) {
  const [kind, label] = tableState(table, now);
  const row = element("li", "row table");
  row.append(
    tableName(String(table.table)),
    element("span", "table-status " + kind, label),
    confirmedAge(table, now)
  );
  return row;
}

function reasonRow(fallback, top, sent) {
  const row = element("li", "row reason");
  const label = element("div", "reason-text");
  label.append(element("code", "reason-key", fallback.reason));
  const line = meaning(fallback.reason);
  if (line) label.append(element("p", "meaning", line));
  const track = element("div", "track");
  const fill = element("div", "fill");
  fill.style.width = (top > 0 ? (100 * fallback.count) / top : 0) + "%";
  track.append(fill);
  row.append(label, track, element("span", "count", number(fallback.count)), element("span", "share", percent(fallback.count, sent)));
  return row;
}

function renderStatements(status) {
  const statements = status.statements;
  const answered = statements ? statements.superheavy : null;
  const sent = statements ? statements.snowflake : null;
  const routed = statements ? answered + sent : 0;
  text("hit-rate", percent(answered, routed));
  text("answered", number(answered));
  text("sent", number(sent));
  byId("counts").hidden = !statements;
  text(
    "counts",
    statements
      ? number(answered) + " of " + number(routed) + " driver statements since Superheavy started. " +
          number(sent) + " went to Snowflake."
      : ""
  );
  byId("split-bar").hidden = !(routed > 0);
  const bar = byId("answered-bar");
  bar.hidden = !(answered > 0);
  bar.style.width = (routed > 0 ? (100 * answered) / routed : 0) + "%";

  const reasons = status.fallbacks;
  byId("reasons").hidden = !Array.isArray(reasons);
  if (!Array.isArray(reasons)) return;
  const top = reasons.reduce((most, f) => Math.max(most, f.count), 0);
  byId("fallbacks").replaceChildren(...reasons.map((f) => reasonRow(f, top, sent)));
  byId("no-fallbacks").hidden = reasons.length > 0;
  byId("reasons-share").hidden = reasons.length === 0;
  text("reasons-share", "Share of " + number(sent) + " sent to Snowflake");
}

function renderSavings(savings) {
  byId("savings").hidden = !savings;
  byId("no-estimate").hidden = !!savings;
  if (!savings) return;
  const low = savings.net_low_usd_per_month;
  const high = savings.net_high_usd_per_month;
  text("savings-month", range(low, high));
  text("savings-year", range(12 * low, 12 * high) + " a year");
  text(
    "savings-source",
    savings.lookback_days
      ? "From the estimate of " + number(Math.round(savings.lookback_days)) + " days of usage logs."
      : "From the estimate."
  );
}

function renderTables(status, now) {
  const list = Array.isArray(status.tables) ? status.tables : [];
  byId("tables-section").hidden = status.bypass === null;
  text("first-copy-progress", list.filter((t) => t.copied_at).length + " of " + list.length + " copied");
  byId("first-copy").hidden = !list.some(
    (t) => (t.state === "copying" || t.state === "not_copied") && !t.copied_at
  );

  const current = list.filter((t) => t.state === "confirmed");
  const listed = list.length > 0 && !status.tables_error;
  const allCurrent = listed && current.length === list.length;
  if (tablesAuto !== allCurrent) {
    tablesAuto = allCurrent;
    tablesChoice = null;
  }
  const open = !listed || (tablesChoice === null ? !allCurrent : tablesChoice);

  byId("tables-section").className = open ? "tables open" : "tables closed";
  byId("tables-summary").hidden = open;
  byId("tables-heading").hidden = !open;
  byId("tables").hidden = !open || !listed;
  byId("tables-columns").hidden = !open || !listed;
  const toggle = byId("tables-toggle");
  toggle.hidden = !listed;
  toggle.textContent = open ? "Hide tables" : "Show tables";
  toggle.setAttribute("aria-expanded", String(open));

  text("tables-count", listed ? current.length + " of " + list.length + " current" : "");
  text("summary-count", current.length + " of " + list.length + " tables current");
  byId("summary-icon").className = "icon " + (allCurrent ? "current" : "changed");
  const ages = current.map((t) => secondsSince(t.confirmed_at, now));
  text(
    "summary-detail",
    allCurrent && !ages.includes(null)
      ? "all confirmed equal to Snowflake within the last " + atMost(Math.max(...ages))
      : ""
  );

  byId("tables").replaceChildren(...(listed ? list.map((t) => tableRow(t, now)) : []));
  const note = byId("tables-note");
  note.hidden = listed;
  note.textContent = status.tables_error ? "The table list cannot be read right now." : "No table is copied yet.";
}

function servers(counted) {
  if (!counted) return "";
  if (counted.total === null) return "Other servers not found";
  if (counted.reporting < counted.total) return counted.reporting + " of " + counted.total + " servers reporting";
  return counted.total > 1 ? counted.total + " servers" : "";
}

function render(status, now) {
  text("version", "superheavy " + status.version);
  text("uptime", "Up " + duration(status.uptime_seconds));
  text("servers", servers(status.servers));
  byId("servers").hidden = !servers(status.servers);
  text("updated", "Updated " + new Date(now).toLocaleTimeString("en-US"));
  byId("bypass-on").hidden = status.bypass !== true;
  byId("no-copy").hidden = status.bypass !== null;
  renderStatements(status);
  renderSavings(status.savings);
  renderTables(status, now);
}

async function refresh() {
  let status;
  try {
    const response = await fetch("/api/status", { cache: "no-store" });
    if (!response.ok) throw new Error(String(response.status));
    status = await response.json();
  } catch (_) {
    byId("unreachable").hidden = last === null;
    byId("no-answer").hidden = last !== null;
    return;
  }
  byId("unreachable").hidden = true;
  byId("no-answer").hidden = true;
  last = status;
  lastAt = Date.now();
  render(last, lastAt);
}

byId("tables-toggle").addEventListener("click", () => {
  if (!last) return;
  tablesChoice = byId("tables-toggle").getAttribute("aria-expanded") !== "true";
  render(last, lastAt);
});

refresh();
setInterval(refresh, REFRESH_MS);
