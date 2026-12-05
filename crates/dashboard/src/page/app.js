"use strict";

const STATES = {
  confirmed: "confirmed",
  changed: "changed at source, recopy pending",
  copying: "copying",
  not_copied: "not copied yet",
};

function byId(id) {
  return document.getElementById(id);
}

function text(id, value) {
  byId(id).textContent = value;
}

function number(value) {
  return value === null || value === undefined ? "-" : Number(value).toLocaleString("en-US");
}

function dollars(value) {
  const rounded = Math.round(value);
  return (rounded < 0 ? "-$" : "$") + Math.abs(rounded).toLocaleString("en-US");
}

function percent(part, whole) {
  return whole > 0 ? Math.round((100 * part) / whole) + "%" : "-";
}

function when(value) {
  return value ? value.replace("T", " ").replace("Z", " UTC") : "-";
}

function duration(seconds) {
  const days = Math.floor(seconds / 86400);
  const hours = Math.floor((seconds % 86400) / 3600);
  const minutes = Math.floor((seconds % 3600) / 60);
  if (days > 0) return days + " d " + hours + " h";
  if (hours > 0) return hours + " h " + minutes + " min";
  return minutes + " min";
}

function row(cells) {
  const tr = document.createElement("tr");
  for (const [value, numeric] of cells) {
    const td = document.createElement("td");
    td.textContent = value;
    if (numeric) td.className = "num";
    tr.appendChild(td);
  }
  return tr;
}

function render(status) {
  text("version", "superheavy " + status.version + ".");
  text("uptime", "Up " + duration(status.uptime_seconds) + ".");
  text("updated", "Updated " + new Date().toLocaleTimeString("en-US") + ".");

  const statements = status.statements || { mirror: null, snowflake: null, hit_rate: null };
  const routed = statements.mirror + statements.snowflake;
  text("mirror", number(statements.mirror));
  text("snowflake", number(statements.snowflake));
  text("hit-rate", statements.hit_rate === null ? "-" : percent(statements.mirror, routed));
  byId("hit-bar").style.width = (statements.hit_rate === null ? 0 : 100 * statements.hit_rate) + "%";
  text(
    "counts-note",
    status.statements
      ? "Driver statements the mirror's router decided on since the front door started. SQL API requests are not counted."
      : "This front door has no mirror, so it sends every query to Snowflake and counts none."
  );
  text("bypass", status.bypass === null ? "no mirror" : status.bypass ? "on" : "off");
  byId("bypass").className = status.bypass ? "warning" : "";

  const savings = status.savings;
  text(
    "savings",
    savings
      ? dollars(savings.net_low_usd_per_month) + " to " + dollars(savings.net_high_usd_per_month) +
        " a month (" + dollars(12 * savings.net_low_usd_per_month) + " to " +
        dollars(12 * savings.net_high_usd_per_month) + " a year), from the estimate" +
        (savings.lookback_days ? " of " + number(Math.round(savings.lookback_days)) + " days of usage logs." : ".")
      : "No estimate. Run superheavy estimate and set estimate under [ui] to the CSV it writes."
  );

  const reasons = status.fallbacks || [];
  const fallbacks = byId("fallbacks");
  fallbacks.replaceChildren(
    ...reasons.map((f) => row([[f.reason, false], [number(f.count), true], [percent(f.count, statements.snowflake), true]]))
  );
  byId("no-fallbacks").hidden = !status.fallbacks || reasons.length > 0;

  const tables = byId("tables");
  const list = status.tables || [];
  tables.replaceChildren(
    ...list.map((t) =>
      row([
        [t.table, false],
        [STATES[t.state] || t.state, false],
        [number(t.rows), true],
        [when(t.copied_at), false],
        [when(t.confirmed_at), false],
        [when(t.changed_at), false],
      ])
    )
  );
  text(
    "tables-note",
    status.tables_error
      ? "Not shown: " + status.tables_error + "."
      : list.length === 0
        ? status.bypass === null
          ? "This front door has no mirror."
          : "The mirror holds no table yet."
        : ""
  );
}

async function refresh() {
  try {
    const response = await fetch("/api/status", { cache: "no-store" });
    if (!response.ok) throw new Error(String(response.status));
    render(await response.json());
    byId("error").hidden = true;
  } catch (_) {
    byId("error").hidden = false;
  }
}

refresh();
setInterval(refresh, 5000);
