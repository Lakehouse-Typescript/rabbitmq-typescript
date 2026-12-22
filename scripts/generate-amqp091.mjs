import { readFileSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, resolve } from "node:path";
import { XMLParser } from "fast-xml-parser";

const root = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const specPath = resolve(root, "spec/amqp0-9-1.stripped.extended.xml");
const outputPath = resolve(root, "src/protocol/amqp091/method-definitions.generated.ts");
const parsed = new XMLParser({
  ignoreAttributes: false,
  attributeNamePrefix: "",
}).parse(readFileSync(specPath, "utf8"));
const amqp = parsed.amqp;

if (amqp.major !== "0" || amqp.minor !== "9" || amqp.revision !== "1") {
  throw new Error("Expected the AMQP 0-9-1 machine-readable specification");
}

const domains = new Map(asArray(amqp.domain).map((domain) => [domain.name, domain.type]));
const definitions = {};

for (const classDefinition of asArray(amqp.class)) {
  const classId = parseIndex(classDefinition.index, "class index");
  for (const method of asArray(classDefinition.method)) {
    const methodName = classDefinition.name + "." + method.name;
    const methodId = parseIndex(method.index, "method index");
    const fields = asArray(method.field).map((field) => ({
      name: field.name,
      type: resolveWireType(field.type ?? domains.get(field.domain), domains),
      reserved: field.reserved === "1",
    }));
    definitions[methodName] = {
      classId,
      methodId,
      fields,
      hasContent: method.content === "1",
    };
  }
}

const source = [
  "export const AMQP_METHOD_DEFINITIONS = ",
  JSON.stringify(definitions, null, 2),
  " as const;\n",
].join("");
writeFileSync(outputPath, source);

function asArray(value) {
  if (value === undefined || value === null) {
    return [];
  }
  return Array.isArray(value) ? value : [value];
}

function parseIndex(value, label) {
  const result = Number(value);
  if (!Number.isInteger(result) || result < 0 || result > 0xffff) {
    throw new Error("Invalid " + label + ": " + String(value));
  }
  return result;
}

function resolveWireType(type, domainMap) {
  let resolved = type;
  const seen = new Set();
  while (domainMap.has(resolved) && !seen.has(resolved)) {
    seen.add(resolved);
    resolved = domainMap.get(resolved);
  }
  const supported = new Set([
    "bit",
    "octet",
    "short",
    "long",
    "longlong",
    "shortstr",
    "longstr",
    "table",
    "timestamp",
  ]);
  if (!supported.has(resolved)) {
    throw new Error("Unsupported AMQP method wire type: " + String(resolved));
  }
  return resolved;
}
