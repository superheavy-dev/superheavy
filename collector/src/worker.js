import { hasDuplicateMember, schema, validate } from "./validate.js";

const MAX_POINTS = 250;
const DIMENSIONS = 10;

function dimensions(name, event) {
  const labels = [];
  for (const [key, spec] of Object.entries(schema.events[name].fields)) {
    const value = event[key];
    if (spec.enum || spec.pattern || spec.type === "boolean") {
      labels.push(value === undefined ? "" : String(value));
    }
  }
  return labels.slice(0, DIMENSIONS);
}

function metrics(name, event) {
  const out = [];
  for (const [key, spec] of Object.entries(schema.events[name].fields)) {
    const value = event[key];
    if (value === undefined) continue;
    if (spec.type === "integer" || spec.type === "number") out.push([key, value]);
    else if (spec.list) for (const item of value) out.push([key + "." + item, 1]);
    else if (spec.map) for (const [k, v] of Object.entries(value)) out.push([key + "." + k, v]);
  }
  out.push(["events", 1]);
  return out;
}

/**
 * One Analytics Engine data point per number in each event. blob1 is the event, blob2 the
 * metric, blob3..blob8 the product, version, os, arch, country and agent, and blob9..blob18 the
 * event's enum, pattern and boolean fields in schema order. double1 is the value and index1 the
 * install id.
 */
export function points(batch, country) {
  const out = [];
  for (const event of batch.events) {
    const common = [
      batch.product,
      batch.version,
      batch.os,
      batch.arch,
      country,
      batch.agent,
    ];
    const labels = dimensions(event.event, event);
    for (const [metric, value] of metrics(event.event, event)) {
      if (out.length >= MAX_POINTS) return out;
      out.push({
        indexes: [batch.install_id],
        blobs: [event.event, metric, ...common, ...labels],
        doubles: [value],
      });
    }
  }
  return out;
}

/**
 * The PostHog /batch/ body for BATCH: one event per telemetry event, named after it, with the
 * install id as distinct id, the envelope and event fields as properties, and no person profile
 * or GeoIP lookup.
 */
export function capture(batch, country, apiKey, now) {
  const { events, install_id, ...envelope } = batch;
  const timestamp = now.toISOString();
  return {
    api_key: apiKey,
    batch: events.map(({ event, ...fields }) => ({
      event,
      distinct_id: install_id,
      timestamp,
      properties: {
        ...envelope,
        ...fields,
        country,
        $process_person_profile: false,
        $geoip_disable: true,
      },
    })),
  };
}

async function forward(env, body) {
  try {
    await fetch(new URL("/batch/", env.POSTHOG_HOST), {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
      redirect: "manual",
      signal: AbortSignal.timeout(5000),
    });
  } catch {}
}

function day(now) {
  return now.toISOString().slice(0, 10).replaceAll("-", "/");
}

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    if (url.pathname !== "/v1/batch") return new Response(null, { status: 404 });
    if (request.method !== "POST") return new Response(null, { status: 405 });
    const length = Number(request.headers.get("content-length") ?? "0");
    if (length > schema.limits.max_batch_bytes) return new Response(null, { status: 413 });
    const text = await request.text();
    if (text.length > schema.limits.max_batch_bytes) return new Response(null, { status: 413 });
    if (hasDuplicateMember(text)) return new Response(null, { status: 400 });
    let batch;
    try {
      batch = JSON.parse(text);
    } catch {
      return new Response(null, { status: 400 });
    }
    if (validate(batch) !== null) return new Response(null, { status: 400 });

    const country = /^[A-Z]{2}$/.test(request.cf?.country ?? "") ? request.cf.country : "XX";
    for (const point of points(batch, country)) env.TELEMETRY?.writeDataPoint(point);
    const now = new Date();
    let work = Promise.resolve();
    if (env.RAW) {
      const key = "batches/" + day(now) + "/" + crypto.randomUUID() + ".json";
      const stored = JSON.stringify({ received_at: now.toISOString(), country, batch });
      work = env.RAW.put(key, stored, { httpMetadata: { contentType: "application/json" } });
    }
    if (env.POSTHOG_KEY && env.POSTHOG_HOST) {
      const body = capture(batch, country, env.POSTHOG_KEY, now);
      work = work.finally(() => forward(env, body));
    }
    if (ctx?.waitUntil) ctx.waitUntil(work);
    else await work;
    return new Response(null, { status: 204 });
  },
};
