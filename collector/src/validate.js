import schema from "../schema.json" with { type: "json" };

const UUID_V4 = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

export { schema };

function isObject(value) {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function checkType(type, value) {
  switch (type) {
    case "integer":
      return Number.isSafeInteger(value) && value >= 0;
    case "number":
      return typeof value === "number" && Number.isFinite(value);
    case "boolean":
      return typeof value === "boolean";
    case "uuid":
      return typeof value === "string" && UUID_V4.test(value);
    case "events":
      return Array.isArray(value);
    default:
      return false;
  }
}

function check(spec, value) {
  if (Object.hasOwn(spec, "const")) return value === spec.const;
  if (spec.enum) return typeof value === "string" && spec.enum.includes(value);
  if (spec.pattern) return typeof value === "string" && new RegExp(spec.pattern).test(value);
  if (spec.list) {
    if (!Array.isArray(value)) return false;
    const seen = new Set();
    for (const item of value) {
      if (typeof item !== "string" || !spec.list.includes(item) || seen.has(item)) return false;
      seen.add(item);
    }
    return true;
  }
  if (spec.map) {
    if (!isObject(value)) return false;
    const entries = Object.entries(value);
    if (entries.length > schema.limits.max_map_entries) return false;
    return entries.every(([key, v]) => {
      const keyOk = spec.map.enum
        ? spec.map.enum.includes(key)
        : spec.map.pattern
          ? new RegExp(spec.map.pattern).test(key)
          : false;
      return keyOk && checkType(spec.values, v);
    });
  }
  return checkType(spec.type, value);
}

function checkObject(value, fields, extra, what) {
  if (!isObject(value)) return what + " is not an object";
  for (const key of Object.keys(value)) {
    if (!Object.hasOwn(fields, key) && !extra.includes(key)) {
      return what + "." + key + " is not in the schema";
    }
  }
  for (const [key, spec] of Object.entries(fields)) {
    if (!Object.hasOwn(value, key)) {
      if (spec.optional) continue;
      return what + "." + key + " is missing";
    }
    if (!check(spec, value[key])) return what + "." + key + " has the wrong type or value";
  }
  return null;
}

/** Returns null when BATCH matches the schema, else the first reason it does not. */
export function validate(batch) {
  const error = checkObject(batch, schema.envelope, [], "batch");
  if (error) return error;
  const events = batch.events;
  if (events.length === 0 || events.length > schema.limits.max_events) {
    return events.length + " events";
  }
  for (const event of events) {
    if (!isObject(event) || typeof event.event !== "string") return "an event has no name";
    if (!Object.hasOwn(schema.events, event.event)) return "unknown event " + event.event;
    const eventError = checkObject(event, schema.events[event.event].fields, ["event"], event.event);
    if (eventError) return eventError;
  }
  return null;
}
