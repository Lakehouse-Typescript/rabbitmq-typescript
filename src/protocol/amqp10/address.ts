export type RabbitMqAmqp10AddressOptions = {
  readonly allowDeprecatedV1?: boolean;
};

export type RabbitMqAmqp10Address =
  | { readonly kind: "queue"; readonly queue: string; readonly autoDeclare?: boolean }
  | {
    readonly kind: "exchange";
    readonly exchange: string;
    readonly routingKey: string;
    readonly routingKeyFromSubject?: boolean;
  }
  | { readonly kind: "anonymous" };

export type RabbitMqAmqp10SourceAddress =
  | { readonly kind: "queue"; readonly queue: string; readonly autoDeclare?: boolean }
  | { readonly kind: "exchange"; readonly exchange: string; readonly bindingKey: string };

export function parseRabbitMqAmqp10TargetAddress(
  address: string | null,
  options: RabbitMqAmqp10AddressOptions = {},
): RabbitMqAmqp10Address {
  if (address === null) return { kind: "anonymous" };
  if (address.startsWith("/queues/") || address.startsWith("/exchanges/")) {
    return parseTargetAddressV2(address);
  }
  if (options.allowDeprecatedV1 !== true) {
    throw new RangeError("AMQP 1.0 address v1 is not enabled");
  }
  return parseTargetAddressV1(address);
}

export function parseRabbitMqAmqp10SourceAddress(
  address: string | null,
  options: RabbitMqAmqp10AddressOptions = {},
): RabbitMqAmqp10SourceAddress {
  if (address === null) throw new RangeError("AMQP 1.0 source address must use /queues/:queue");
  if (address.startsWith("/queues/")) {
    const parts = parseAddressParts(address);
    if (parts[0] !== "queues" || parts.length !== 2) {
      throw new RangeError("AMQP 1.0 source address must use /queues/:queue");
    }
    return { kind: "queue", queue: requireAddressPart(parts[1], "queue") };
  }
  if (address.startsWith("/exchanges/")) {
    throw new RangeError("AMQP 1.0 source address must use /queues/:queue");
  }
  if (options.allowDeprecatedV1 !== true) {
    throw new RangeError("AMQP 1.0 address v1 is not enabled");
  }
  return parseSourceAddressV1(address);
}

function parseTargetAddressV2(address: string): RabbitMqAmqp10Address {
  const parts = parseAddressParts(address);
  if (parts[0] === "queues" && parts.length === 2) {
    return { kind: "queue", queue: requireAddressPart(parts[1], "queue") };
  }
  if (parts[0] === "exchanges" && parts.length === 2) {
    return {
      kind: "exchange",
      exchange: requireAddressPart(parts[1], "exchange"),
      routingKey: "",
    };
  }
  if (parts[0] === "exchanges" && parts.length === 3) {
    return {
      kind: "exchange",
      exchange: requireAddressPart(parts[1], "exchange"),
      routingKey: requireAddressPart(parts[2], "routing key", true),
    };
  }
  throw new RangeError("AMQP 1.0 target address must use /queues/:queue or /exchanges/:exchange[/routing-key]");
}

function parseTargetAddressV1(address: string): RabbitMqAmqp10Address {
  const parts = address.split("/");
  if (parts.length === 1 && parts[0]!.length > 0) {
    return { kind: "queue", queue: unescapeAddressV1Part(parts[0]!), autoDeclare: true };
  }
  if (parts[0] !== "") throw new RangeError("AMQP 1.0 target address v1 is invalid");
  if (parts[1] === "exchange" && (parts.length === 3 || parts.length === 4)) {
    const exchange = requireAddressPart(unescapeAddressV1Part(parts[2]!), "exchange");
    const routingKey = parts.length === 4 ? unescapeAddressV1Part(parts[3]!) : "";
    return {
      kind: "exchange",
      exchange,
      routingKey,
      ...(parts.length === 3 || routingKey.length === 0 ? { routingKeyFromSubject: true } : {}),
    };
  }
  if (parts[1] === "topic" && parts.length === 3) {
    return {
      kind: "exchange",
      exchange: "amq.topic",
      routingKey: requireAddressPart(unescapeAddressV1Part(parts[2]!), "routing key"),
    };
  }
  if (parts[1] === "amq" && parts[2] === "queue" && parts.length === 4) {
    return { kind: "queue", queue: requireAddressPart(unescapeAddressV1Part(parts[3]!), "queue") };
  }
  if (parts[1] === "queue" && parts.length === 2) {
    return {
      kind: "exchange",
      exchange: "",
      routingKey: "",
      routingKeyFromSubject: true,
    };
  }
  if (parts[1] === "queue" && parts.length === 3) {
    return {
      kind: "queue",
      queue: requireAddressPart(unescapeAddressV1Part(parts[2]!), "queue"),
      autoDeclare: true,
    };
  }
  throw new RangeError("AMQP 1.0 target address v1 is invalid");
}

function parseSourceAddressV1(address: string): RabbitMqAmqp10SourceAddress {
  const parts = address.split("/");
  if (parts.length === 1 && parts[0]!.length > 0) {
    return { kind: "queue", queue: unescapeAddressV1Part(parts[0]!), autoDeclare: true };
  }
  if (parts[0] !== "") throw new RangeError("AMQP 1.0 source address v1 is invalid");
  if (parts[1] === "exchange" && (parts.length === 3 || parts.length === 4)) {
    return {
      kind: "exchange",
      exchange: requireAddressPart(unescapeAddressV1Part(parts[2]!), "exchange"),
      bindingKey: parts.length === 4 ? unescapeAddressV1Part(parts[3]!) : "",
    };
  }
  if (parts[1] === "topic" && parts.length === 3) {
    return {
      kind: "exchange",
      exchange: "amq.topic",
      bindingKey: requireAddressPart(unescapeAddressV1Part(parts[2]!), "binding key"),
    };
  }
  if (parts[1] === "amq" && parts[2] === "queue" && parts.length === 4) {
    return { kind: "queue", queue: requireAddressPart(unescapeAddressV1Part(parts[3]!), "queue") };
  }
  if (parts[1] === "queue" && parts.length === 3) {
    return {
      kind: "queue",
      queue: requireAddressPart(unescapeAddressV1Part(parts[2]!), "queue"),
      autoDeclare: true,
    };
  }
  throw new RangeError("AMQP 1.0 source address v1 is invalid");
}

function parseAddressParts(address: string): string[] {
  if (!address.startsWith("/")) throw new RangeError("AMQP 1.0 address must begin with a slash");
  const encodedParts = address.slice(1).split("/");
  try {
    return encodedParts.map((part) => decodeURIComponent(part));
  } catch {
    throw new RangeError("AMQP 1.0 address contains invalid percent-encoding");
  }
}

function unescapeAddressV1Part(value: string): string {
  return value.replaceAll("%2F", "/");
}

function requireAddressPart(value: string | undefined, name: string, allowEmpty = false): string {
  if (value === undefined || (!allowEmpty && value.length === 0)) {
    throw new RangeError("AMQP 1.0 address " + name + " must not be empty");
  }
  return value;
}
