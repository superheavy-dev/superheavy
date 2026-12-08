import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import vm from "node:vm";

const here = new URL(".", import.meta.url);
const html = readFileSync(new URL("index.html", here), "utf8");
const script = readFileSync(new URL("app.js", here), "utf8");
const troubleshooting = readFileSync(new URL("../../../../docs/troubleshooting.mdx", here), "utf8");

const NOW = Date.parse("2026-11-30T18:42:05Z");

class Node {
  constructor(tag) {
    this.tag = tag;
    this.className = "";
    this.hidden = false;
    this.style = {};
    this.children = [];
    this.attributes = {};
    this.listeners = {};
    this.own = "";
  }
  get textContent() {
    return this.children.length ? this.children.map((c) => c.textContent).filter(Boolean).join(" ") : this.own;
  }
  set textContent(value) {
    this.children = [];
    this.own = String(value);
  }
  append(...nodes) {
    this.children.push(...nodes);
  }
  replaceChildren(...nodes) {
    this.children = nodes;
  }
  setAttribute(name, value) {
    this.attributes[name] = String(value);
  }
  getAttribute(name) {
    return name in this.attributes ? this.attributes[name] : null;
  }
  addEventListener(type, listener) {
    (this.listeners[type] ||= []).push(listener);
  }
  click() {
    for (const listener of this.listeners.click || []) listener();
  }
  find(className) {
    const found = [];
    const walk = (node) => {
      if (node.className.split(" ").includes(className)) found.push(node);
      node.children.forEach(walk);
    };
    this.children.forEach(walk);
    return found;
  }
}

function page(status) {
  const elements = {};
  for (const [, tag, attributes] of html.matchAll(/<([a-z0-9]+)([^>]*)>/g)) {
    const id = attributes.match(/\sid="([^"]+)"/);
    if (!id) continue;
    const node = new Node(tag);
    node.hidden = /\shidden(\s|$)/.test(attributes);
    const className = attributes.match(/\sclass="([^"]+)"/);
    if (className) node.className = className[1];
    for (const [, name, value] of attributes.matchAll(/\s(aria-[a-z]+)="([^"]*)"/g)) node.attributes[name] = value;
    elements[id[1]] = node;
  }
  const answers = { status };
  class FixedDate extends Date {
    constructor(...args) {
      super(...(args.length ? args : [NOW]));
    }
    static now() {
      return NOW;
    }
  }
  const context = vm.createContext({
    document: {
      getElementById: (id) => elements[id] || null,
      createElement: (tag) => new Node(tag),
    },
    fetch: async () => {
      if (answers.status === null) throw new Error("unreachable");
      return { ok: true, json: async () => structuredClone(answers.status) };
    },
    setInterval: () => 0,
    Date: FixedDate,
  });
  for (const [, src] of html.matchAll(/<script src="\/([a-z.]+)" defer><\/script>/g)) {
    vm.runInContext(readFileSync(new URL(src, here), "utf8"), context);
  }
  assert.equal(typeof context.refresh, "function", "the page loads its script");
  return {
    el: (id) => elements[id],
    text: (id) => elements[id].textContent,
    shown: (id) => !elements[id].hidden,
    async load(next) {
      if (next !== undefined) answers.status = next;
      await context.refresh();
    },
    async settle() {
      await new Promise((resolve) => setImmediate(resolve));
    },
    visibleText() {
      return Object.entries(elements)
        .filter(([, node]) => !node.hidden)
        .map(([, node]) => node.textContent)
        .join("\n");
    },
  };
}

function seconds(s) {
  return new Date(NOW - s * 1000).toISOString().replace(/\.\d+Z$/, "Z");
}

function confirmed(name, ageSeconds) {
  return { table: name, state: "confirmed", rows: 1000, copied_at: seconds(3600), confirmed_at: seconds(ageSeconds), changed_at: null };
}

const TABLES = ["CUSTOMERS", "DAILY_METRICS", "ORDER_ITEMS", "ORDERS", "PRODUCTS"].map((t) => "ANALYTICS.PUBLIC." + t);

function live(overrides = {}) {
  return {
    version: "0.1.0",
    uptime_seconds: 6 * 86400 + 4 * 3600,
    statements: { superheavy: 742318, snowflake: 86774, hit_rate: 742318 / 829092 },
    fallbacks: [
      { reason: "not_allowlisted:fn:APPROX_PERCENTILE", count: 31207 },
      { reason: "policy:column", count: 24880 },
      { reason: "not_copied", count: 14960 },
    ],
    bypass: false,
    savings: { net_low_usd_per_month: 2604.9, net_high_usd_per_month: 3707.2, lookback_days: 30 },
    tables: [confirmed(TABLES[0], 41), confirmed(TABLES[1], 120), confirmed(TABLES[2], 5), confirmed(TABLES[3], 12), confirmed(TABLES[4], 41)],
    tables_error: null,
    ...overrides,
  };
}

async function loaded(status) {
  const p = page(status);
  await p.settle();
  return p;
}

test("every table current collapses the tables to one line", async () => {
  const p = await loaded(live());
  assert.ok(p.shown("tables-section"));
  assert.ok(p.shown("tables-summary"));
  assert.ok(!p.shown("tables-columns"));
  assert.equal(p.text("summary-count"), "5 of 5 tables current");
  assert.equal(p.text("summary-detail"), "all confirmed equal to Snowflake within the last 2 min");
  assert.ok(!p.shown("tables"));
  assert.ok(!p.shown("tables-heading"));
  assert.equal(p.text("tables-toggle"), "Show tables");
  assert.equal(p.el("tables-toggle").getAttribute("aria-expanded"), "false");
  assert.ok(!p.shown("first-copy"));
});

test("one table not current expands the tables and lists every one", async () => {
  const tables = live().tables;
  tables[2] = { ...tables[2], state: "changed", changed_at: seconds(180) };
  const p = await loaded(live({ tables }));
  assert.ok(!p.shown("tables-summary"));
  assert.ok(p.shown("tables-heading"));
  assert.ok(p.shown("tables"));
  assert.equal(p.text("tables-count"), "4 of 5 current");
  assert.equal(p.text("tables-toggle"), "Hide tables");
  assert.equal(p.el("tables-toggle").getAttribute("aria-expanded"), "true");
  const rows = p.el("tables").children;
  assert.equal(rows.length, 5);
  assert.ok(p.shown("tables-columns"));
  assert.equal(rows[0].children.at(-1).children[0].className, "age-label");
  assert.match(rows[0].textContent, /CUSTOMERS current Last confirmed\s+41 s ago$/);
  assert.match(rows[2].textContent, /ORDER_ITEMS changed in Snowflake 3 min ago, recopy pending Last confirmed\s+5 s ago$/);
});

test("an oldest confirmation is never understated", async () => {
  const tables = live().tables;
  tables[1] = confirmed(TABLES[1], 175);
  const p = await loaded(live({ tables }));
  assert.equal(p.text("summary-detail"), "all confirmed equal to Snowflake within the last 3 min");
});

test("the toggle overrides the rule until the rule's answer changes", async () => {
  const p = await loaded(live());
  p.el("tables-toggle").click();
  assert.ok(p.shown("tables"));
  assert.equal(p.text("tables-toggle"), "Hide tables");
  await p.load();
  assert.ok(p.shown("tables"), "a refresh keeps the reader's choice");

  const tables = live().tables;
  tables[0] = { ...tables[0], state: "copying" };
  await p.load(live({ tables }));
  p.el("tables-toggle").click();
  assert.ok(!p.shown("tables"));
  assert.equal(p.text("summary-count"), "4 of 5 tables current");
  assert.equal(p.text("summary-detail"), "");

  await p.load(live());
  assert.ok(!p.shown("tables"), "every table current again collapses");
  tables[0] = { ...tables[0], state: "changed", changed_at: seconds(10) };
  await p.load(live({ tables }));
  assert.ok(p.shown("tables"), "a table falling behind opens the tables again");
});

test("no tables or an unreadable table list never collapse to a count", async () => {
  for (const [overrides, note] of [
    [{ tables: [] }, "No table is copied yet."],
    [{ tables: null, tables_error: "the catalog cannot be read" }, "The table list cannot be read right now."],
  ]) {
    const p = await loaded(live(overrides));
    assert.ok(p.shown("tables-heading"));
    assert.ok(!p.shown("tables-summary"));
    assert.ok(!p.shown("tables-toggle"));
    assert.ok(!p.shown("tables"));
    assert.ok(!p.shown("tables-columns"));
    assert.equal(p.text("tables-note"), note);
    assert.ok(p.shown("tables-note"));
  }
});

test("first sync shows the first-copy note and every table", async () => {
  const p = await loaded(
    live({
      uptime_seconds: 240,
      statements: { superheavy: 96, snowflake: 1284, hit_rate: 96 / 1380 },
      fallbacks: [{ reason: "no_common_instant", count: 1031 }],
      savings: null,
      tables: [
        { table: TABLES[0], state: "copying", rows: null, copied_at: null, confirmed_at: null, changed_at: null },
        { table: TABLES[1], state: "not_copied", rows: null, copied_at: null, confirmed_at: null, changed_at: null },
        confirmed(TABLES[4], 8),
      ],
    })
  );
  assert.ok(p.shown("first-copy"));
  assert.equal(p.text("first-copy-progress"), "1 of 3 copied");
  assert.equal(p.text("hit-rate"), "7%");
  assert.equal(p.text("uptime"), "Up 4 min");
  assert.equal(p.text("counts"), "96 of 1,380 driver statements since Superheavy started. 1,284 went to Snowflake.");
  assert.ok(p.shown("no-estimate"));
  assert.ok(!p.shown("savings"));
  assert.ok(p.shown("tables"));
  assert.equal(p.text("tables-count"), "1 of 3 current");
  const rows = p.el("tables").children.map((r) => r.textContent);
  assert.match(rows[0], /CUSTOMERS copying Last confirmed\s+—$/);
  assert.match(rows[1], /DAILY_METRICS not copied yet Last confirmed\s+—$/);
  assert.match(rows[2], /PRODUCTS current Last confirmed\s+8 s ago$/);
});

test("a recopy of a table that has a copy is not a first copy", async () => {
  const tables = live().tables;
  tables[0] = { ...tables[0], state: "copying" };
  const p = await loaded(live({ tables }));
  assert.ok(!p.shown("first-copy"));
  assert.ok(p.shown("tables"));
});

test("the hero, the split and the savings read from the counts and the estimate", async () => {
  const p = await loaded(live());
  assert.equal(p.text("hit-rate"), "90%");
  assert.equal(p.text("version"), "superheavy 0.1.0");
  assert.equal(p.text("uptime"), "Up 6 d 4 h");
  assert.equal(p.text("counts"), "742,318 of 829,092 driver statements since Superheavy started. 86,774 went to Snowflake.");
  assert.equal(p.text("answered"), "742,318");
  assert.equal(p.text("sent"), "86,774");
  assert.equal(p.el("answered-bar").style.width, (100 * 742318) / 829092 + "%");
  assert.equal(p.text("savings-month"), "$2,605–$3,707");
  assert.equal(p.text("savings-year"), "$31,259–$44,486 a year");
  assert.equal(p.text("savings-source"), "From the estimate of 30 days of usage logs.");
  assert.equal(p.text("reasons-share"), "Share of 86,774 sent to Snowflake");
  const [first, , third] = p.el("fallbacks").children;
  assert.equal(first.find("fill")[0].style.width, "100%");
  assert.equal(first.find("share")[0].textContent, "36%");
  assert.equal(third.find("fill")[0].style.width, (100 * 14960) / 31207 + "%");
});

test("bypass, no copy and an unanswered fetch each say so", async () => {
  let p = await loaded(live({ bypass: true }));
  assert.ok(p.shown("bypass-on"));
  assert.ok(!p.shown("no-copy"));

  p = await loaded(live({ bypass: null, statements: null, fallbacks: null, tables: [] }));
  assert.ok(p.shown("no-copy"));
  assert.ok(!p.shown("reasons"));
  assert.ok(!p.shown("tables-section"));
  assert.ok(!p.shown("counts"));
  assert.ok(!p.shown("split-bar"), "nothing measured draws no split");
  assert.equal(p.text("hit-rate"), "-");

  p = await loaded(live({ statements: { superheavy: 0, snowflake: 0, hit_rate: null }, fallbacks: [] }));
  assert.ok(!p.shown("split-bar"));

  p = await loaded(live());
  assert.ok(!p.shown("unreachable"));
  await p.load(null);
  assert.ok(p.shown("unreachable"));
  assert.ok(!p.shown("no-answer"));
  assert.equal(p.text("hit-rate"), "90%", "the last answer stays on the page");

  p = await loaded(null);
  assert.ok(p.shown("no-answer"), "a first outage claims no last answer");
  assert.ok(!p.shown("unreachable"));
  assert.ok(!p.shown("split-bar"), "a first outage draws no split");
  await p.load(live());
  assert.ok(!p.shown("no-answer"));
});

test("the servers line appears only when more than one server is counted or one is missing", async () => {
  let p = await loaded(live());
  assert.ok(!p.shown("servers"), "one server says nothing about servers");

  p = await loaded(live({ servers: { reporting: 1, total: 1 } }));
  assert.ok(!p.shown("servers"));

  p = await loaded(live({ servers: { reporting: 3, total: 3 } }));
  assert.ok(p.shown("servers"));
  assert.equal(p.text("servers"), "3 servers");

  p = await loaded(live({ servers: { reporting: 2, total: 3 } }));
  assert.equal(p.text("servers"), "2 of 3 servers reporting");

  p = await loaded(live({ servers: { reporting: 1, total: null } }));
  assert.equal(p.text("servers"), "Other servers not found");

  await p.load(live());
  assert.ok(!p.shown("servers"), "the line goes when the answer drops it");
});

function documentedMeanings() {
  const section = troubleshooting.split("## Why statements go to Snowflake")[1].split("\n## ")[0];
  const meanings = new Map();
  for (const line of section.split("\n")) {
    const cells = line.split("|").map((c) => c.trim());
    if (cells.length < 4 || !cells[1].startsWith("`")) continue;
    const meaning = cells[2].replace(/, such as `[^`]*`/, "");
    for (const key of cells[1].matchAll(/`([^`]+)`/g)) meanings.set(key[1], meaning);
  }
  return meanings;
}

test("every reason in the troubleshooting guide shows its meaning line from the guide", async () => {
  const meanings = documentedMeanings();
  assert.ok(meanings.size >= 20, "the guide's reason table was found");
  const reasons = [...meanings.keys()].map((key) => key.replace(/\.\.\.$/, "fn:APPROX_PERCENTILE"));
  const p = await loaded(live({ fallbacks: reasons.map((reason, i) => ({ reason, count: 100 - i })) }));
  const rows = p.el("fallbacks").children;
  assert.equal(rows.length, reasons.length);
  [...meanings.values()].forEach((meaning, i) => {
    assert.equal(rows[i].find("reason-key")[0].textContent, reasons[i]);
    assert.equal(rows[i].find("meaning")[0]?.textContent, meaning, reasons[i]);
  });
});

test("a reason the guide does not list shows its key and no meaning line", async () => {
  const p = await loaded(live({ fallbacks: [{ reason: "session:autocommit", count: 3 }, { reason: "constructor", count: 2 }] }));
  for (const row of p.el("fallbacks").children) {
    assert.equal(row.find("meaning").length, 0);
  }
  assert.equal(p.el("fallbacks").children[0].find("reason-key")[0].textContent, "session:autocommit");
});

test("no reasons yet says so", async () => {
  const p = await loaded(live({ fallbacks: [] }));
  assert.ok(p.shown("no-fallbacks"));
  assert.ok(!p.shown("reasons-share"));
});

test("the page names no internal component outside the guide's reason lines", async () => {
  const statusText = html.replace(/<[^>]*>/g, " ");
  const states = [
    live({ fallbacks: [...documentedMeanings().keys()].map((reason, i) => ({ reason, count: 50 - i })) }),
    live(),
    live({ bypass: true, savings: null, tables: [], fallbacks: [] }),
    live({ bypass: null, statements: null, fallbacks: null, tables: [] }),
    live({ tables: null, tables_error: "the catalog cannot be read" }),
  ];
  for (const status of states) {
    const p = await loaded(status);
    for (const meaning of p.el("fallbacks").find("meaning")) meaning.textContent = "";
    for (const words of [statusText, p.visibleText()]) {
      assert.doesNotMatch(words, /front[ -]?door|mirror/i);
    }
  }
});

test("the page wires exactly its own script and stylesheet", () => {
  assert.equal(html.match(/<script\b/g).length, 1);
  assert.match(html, /<script src="\/app\.js" defer><\/script>/);
  assert.match(html, /<link rel="stylesheet" href="\/app\.css">/);
  assert.match(html, /id="tables-columns"[^>]*><span>Table<\/span><span>Status<\/span><span>Last confirmed<\/span>/);
  const ids = new Set([...html.matchAll(/\sid="([^"]+)"/g)].map((m) => m[1]));
  for (const [, id] of script.matchAll(/(?:byId|text)\("([^"]+)"/g)) {
    assert.ok(ids.has(id), id + " is in the page");
  }
});
