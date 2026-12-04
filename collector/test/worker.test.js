import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync, readdirSync } from "node:fs";

import worker, { points } from "../src/worker.js";
import { validate } from "../src/validate.js";

const fixtures = new URL("./fixtures/", import.meta.url);
const accepted = JSON.parse(readFileSync(new URL("accepted.json", fixtures), "utf8"));
const corpus = (directory) =>
  readdirSync(new URL(directory, fixtures)).map((name) => [
    name,
    readFileSync(new URL(directory + name, fixtures), "utf8"),
  ]);
const rejected = corpus("rejected/");

function environment() {
  const written = [];
  const stored = [];
  return {
    written,
    stored,
    env: {
      TELEMETRY: { writeDataPoint: (point) => written.push(point) },
      RAW: { put: async (key, body) => stored.push({ key, body }) },
    },
  };
}

function post(body, headers = {}) {
  const request = new Request("https://telemetry.superheavy.dev/v1/batch", {
    method: "POST",
    headers: { "content-type": "application/json", "cf-connecting-ip": "203.0.113.7", ...headers },
    body: typeof body === "string" ? body : JSON.stringify(body),
  });
  request.cf = { country: "US" };
  return request;
}

test("the batch the client builds is accepted and stored without the IP address", async () => {
  assert.equal(validate(accepted), null);
  const { env, written, stored } = environment();
  const response = await worker.fetch(post(accepted), env);
  assert.equal(response.status, 204);
  assert.equal(stored.length, 1);
  assert.match(stored[0].key, /^batches\/\d{4}\/\d{2}\/\d{2}\/[0-9a-f-]{36}\.json$/);
  assert.ok(!stored[0].body.includes("203.0.113.7"));
  assert.equal(JSON.parse(stored[0].body).country, "US");
  assert.ok(written.length > 0);
  for (const point of written) {
    assert.ok(!JSON.stringify(point).includes("203.0.113.7"));
    assert.equal(point.indexes[0], accepted.install_id);
    assert.ok(point.blobs.length <= 20);
    assert.equal(point.doubles.length, 1);
  }
});

test("data points carry each number with the event's labels", () => {
  const written = points(accepted, "US");
  const command = written.find((p) => p.blobs[0] === "command" && p.blobs[1] === "duration_ms");
  assert.deepEqual(command.blobs.slice(2, 8), ["estimate", "0.0.0", "linux", "x86_64", "US", "none"]);
  assert.deepEqual(command.blobs.slice(8), ["estimate", "ok", ""]);
  assert.equal(command.doubles[0], 1234);
  const savings = written.find((p) => p.blobs[0] === "estimate" && p.blobs[1] === "savings_low_pct");
  assert.equal(savings.doubles[0], 12.5);
  const flag = written.find((p) => p.blobs[1] === "flags.json");
  assert.equal(flag.doubles[0], 1);
  const reason = written.find((p) => p.blobs[1] === "block_reasons.unsupported_type:geography");
  assert.equal(reason.doubles[0], 1);
});

for (const [name, text] of rejected) {
  test("rejects " + name, async () => {
    assert.notEqual(validate(JSON.parse(text)), null);
    const { env, written, stored } = environment();
    const response = await worker.fetch(post(text), env);
    assert.equal(response.status, 400);
    assert.equal(written.length, 0);
    assert.equal(stored.length, 0);
  });
}

test("rejects bodies that are too large, not JSON, or not a POST to /v1/batch", async () => {
  const { env, written, stored } = environment();
  assert.equal((await worker.fetch(post("x".repeat(20000)), env)).status, 413);
  assert.equal((await worker.fetch(post("{not json"), env)).status, 400);
  const get = new Request("https://telemetry.superheavy.dev/v1/batch");
  assert.equal((await worker.fetch(get, env)).status, 405);
  const other = new Request("https://telemetry.superheavy.dev/", { method: "POST", body: "{}" });
  assert.equal((await worker.fetch(other, env)).status, 404);
  assert.equal(written.length + stored.length, 0);
});

for (const [name, text] of corpus("accepted/")) {
  test("accepts " + name, async () => {
    assert.equal(validate(JSON.parse(text)), null);
    const { env, stored } = environment();
    const response = await worker.fetch(post(text), env);
    assert.equal(response.status, 204);
    assert.equal(stored.length, 1);
  });
}

test("inherited names, labels outside the fixed lists and other schema versions are rejected", async () => {
  const estimate = accepted.events.findIndex((e) => e.event === "estimate");
  const sync = accepted.events.findIndex((e) => e.event === "sync_plan");
  const mutations = {
    "constructor on the batch": (b) => (b.constructor = { unexpected: "private-sentinel" }),
    "constructor on an event": (b) => (b.events[0].constructor = { unexpected: "private-sentinel" }),
    "toString on an event": (b) => (b.events[0].toString = "private-sentinel"),
    "a table name as a construct": (b) => (b.events[estimate].constructs = { PRIVATE_TABLE_NAME: 1 }),
    "an unknown region": (b) => (b.events[estimate].snowflake_region = "aws_private_account"),
    "an unknown block reason": (b) => (b.events[sync].block_reasons = { "unsupported_type:private": 1 }),
    "schema 2": (b) => (b.schema = 2),
    "an install id that is not RFC 4122": (b) => (b.install_id = "00000000-0000-4000-0000-000000000000"),
    "a name in an error kind": (b) => (b.events[0].error_kind = "statement:private_account"),
    "an integer past 2^53": (b) => (b.cpu_count = 9007199254740993),
  };
  for (const [what, mutate] of Object.entries(mutations)) {
    const batch = structuredClone(accepted);
    mutate(batch);
    const { env, written, stored } = environment();
    const response = await worker.fetch(post(batch), env);
    assert.equal(response.status, 400, what);
    assert.equal(stored.length, 0, what);
    assert.equal(written.length, 0, what);
  }
});
