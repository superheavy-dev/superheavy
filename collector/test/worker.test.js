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

function posthog(answer) {
  const sent = [];
  const original = globalThis.fetch;
  globalThis.fetch = async (url, init) => {
    sent.push({ url: String(url), init, body: JSON.parse(init.body) });
    return answer();
  };
  return { sent, restore: () => (globalThis.fetch = original) };
}

const forwarding = { POSTHOG_KEY: "phc_test", POSTHOG_HOST: "https://us.i.posthog.com" };

function post(body, headers = {}) {
  const request = new Request("https://tel.superheavy.dev/v1/batch", {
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
  const get = new Request("https://tel.superheavy.dev/v1/batch");
  assert.equal((await worker.fetch(get, env)).status, 405);
  const other = new Request("https://tel.superheavy.dev/", { method: "POST", body: "{}" });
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
    "a front door event with a table name as a fallback": (b) =>
      b.events.push({ event: "front_door_statements", period_s: 1, served: 0, live: 1, fallbacks: { "unmirrored:PRIVATE_TABLE": 1 } }),
    "a front door event with a user-defined function as a fallback": (b) =>
      b.events.push({ event: "front_door_statements", period_s: 1, served: 0, live: 1, fallbacks: { "not_allowlisted:fn:PRIVATE_UDF": 1 } }),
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


test("each event of an accepted batch goes to PostHog after it is stored, without a person profile or the IP address", async () => {
  const mock = posthog(() => new Response(null, { status: 200 }));
  try {
    const { env, written, stored } = environment();
    const response = await worker.fetch(post(accepted), { ...env, ...forwarding });
    assert.equal(response.status, 204);
    assert.equal(stored.length, 1);
    assert.ok(written.length > 0);
    assert.equal(mock.sent.length, 1);
    const [{ url, init, body }] = mock.sent;
    assert.equal(url, "https://us.i.posthog.com/batch/");
    assert.equal(init.method, "POST");
    assert.equal(Object.keys(init.headers).join(), "content-type");
    assert.equal(body.api_key, "phc_test");
    assert.deepEqual(
      body.batch.map((e) => e.event),
      accepted.events.map((e) => e.event),
    );
    for (const event of body.batch) {
      assert.equal(event.distinct_id, accepted.install_id);
      assert.equal(event.properties.$process_person_profile, false);
      assert.equal(event.properties.$geoip_disable, true);
      assert.equal(event.properties.product, "estimate");
      assert.equal(event.properties.country, "US");
      assert.equal(event.properties.events, undefined);
    }
    assert.equal(body.batch[0].properties.command, "estimate");
    assert.equal(body.batch[0].properties.duration_ms, 1234);
    assert.ok(!init.body.includes("203.0.113.7"));
  } finally {
    mock.restore();
  }
});

test("nothing goes to PostHog without a key, or for a rejected batch", async () => {
  const mock = posthog(() => new Response(null, { status: 200 }));
  try {
    const { env } = environment();
    assert.equal((await worker.fetch(post(accepted), env)).status, 204);
    for (const [, text] of rejected) {
      assert.equal((await worker.fetch(post(text), { ...env, ...forwarding })).status, 400);
    }
    assert.equal((await worker.fetch(post("{not json"), { ...env, ...forwarding })).status, 400);
    assert.equal(mock.sent.length, 0);
  } finally {
    mock.restore();
  }
});

test("a PostHog error or outage does not fail the batch or its storage", async () => {
  const answers = {
    "a 500": () => new Response(null, { status: 500 }),
    "a redirect": () => new Response(null, { status: 302, headers: { location: "https://example.com/" } }),
    "a network failure": () => Promise.reject(new TypeError("fetch failed")),
  };
  for (const [what, answer] of Object.entries(answers)) {
    const mock = posthog(answer);
    try {
      const { env, written, stored } = environment();
      const response = await worker.fetch(post(accepted), { ...env, ...forwarding });
      assert.equal(response.status, 204, what);
      assert.equal(stored.length, 1, what);
      assert.ok(written.length > 0, what);
      assert.equal(mock.sent.length, 1, what);
    } finally {
      mock.restore();
    }
  }
});

test("the response does not wait for PostHog when the runtime keeps the work alive", async () => {
  const mock = posthog(() => new Promise(() => {}));
  try {
    const { env, stored } = environment();
    const kept = [];
    const response = await worker.fetch(post(accepted), { ...env, ...forwarding }, {
      waitUntil: (promise) => kept.push(promise),
    });
    assert.equal(response.status, 204);
    assert.equal(kept.length, 1);
    await new Promise((resolve) => setTimeout(resolve, 0));
    assert.equal(stored.length, 1);
    assert.equal(mock.sent.length, 1);
  } finally {
    mock.restore();
  }
});

test("a member hidden behind a later member of the same name is rejected", async () => {
  const fixture = readFileSync(new URL("accepted/front-door-statements.json", fixtures), "utf8");
  const valid = JSON.stringify(JSON.parse(fixture));
  const duplicated = [
    valid.replace('"fallbacks":', '"fallbacks":{"PRIVATE_TABLE":1},"fallbacks":'),
    valid.replace('"product":', '"product":"private","product":'),
    valid.replace('"bind_var":', '"bind_var":1,"bind_var":'),
    valid.replace('"bind_var":', '"bind\\u005fvar":1,"bind_var":'),
  ];
  for (const body of duplicated) {
    assert.notEqual(body, valid);
    const { env, written, stored } = environment();
    const response = await worker.fetch(post(body), env);
    assert.equal(response.status, 400, body);
    assert.equal(stored.length + written.length, 0, body);
  }
  const { env } = environment();
  assert.equal((await worker.fetch(post(valid), env)).status, 204);
});
