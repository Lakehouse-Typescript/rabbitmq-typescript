export interface RabbitMqResourcePermissions {
  readonly configure: string;
  readonly write: string;
  readonly read: string;
}

export interface RabbitMqTopicResourcePermissions {
  readonly write: string;
  readonly read: string;
}

export type RabbitMqPermissions = Readonly<
  Record<string, Readonly<Record<string, RabbitMqResourcePermissions>>>
>;

export type RabbitMqTopicPermissions = Readonly<
  Record<
    string,
    Readonly<Record<string, Readonly<Record<string, RabbitMqTopicResourcePermissions>>>>
  >
>;

export interface CompiledResourcePermissions {
  readonly configure: RegExp;
  readonly write: RegExp;
  readonly read: RegExp;
}

export type CompiledRabbitMqPermissions = ReadonlyMap<
  string,
  ReadonlyMap<string, CompiledResourcePermissions>
>;

export interface CompiledTopicResourcePermissions {
  readonly write: RegExp;
  readonly read: RegExp;
}

export type CompiledRabbitMqTopicPermissions = ReadonlyMap<
  string,
  ReadonlyMap<string, ReadonlyMap<string, CompiledTopicResourcePermissions>>
>;

export function compileRabbitMqPermissions(
  permissions: RabbitMqPermissions | undefined,
): CompiledRabbitMqPermissions | undefined {
  if (permissions === undefined) {
    return undefined;
  }
  if (typeof permissions !== "object" || permissions === null || Array.isArray(permissions)) {
    throw new TypeError("permissions must be a record of users and virtual hosts");
  }

  const compiledUsers = new Map<string, ReadonlyMap<string, CompiledResourcePermissions>>();
  for (const [username, virtualHosts] of Object.entries(permissions)) {
    if (typeof virtualHosts !== "object" || virtualHosts === null || Array.isArray(virtualHosts)) {
      throw new TypeError("permissions for user " + username + " must be a record of virtual hosts");
    }
    const compiledVirtualHosts = new Map<string, CompiledResourcePermissions>();
    for (const [virtualHost, patterns] of Object.entries(virtualHosts)) {
      if (typeof patterns !== "object" || patterns === null || Array.isArray(patterns)) {
        throw new TypeError("permissions for user " + username + " in virtual host " + virtualHost + " must be a record");
      }
      compiledVirtualHosts.set(virtualHost, {
        configure: compilePattern(patterns.configure, username, virtualHost, "configure"),
        write: compilePattern(patterns.write, username, virtualHost, "write"),
        read: compilePattern(patterns.read, username, virtualHost, "read"),
      });
    }
    compiledUsers.set(username, compiledVirtualHosts);
  }
  return compiledUsers;
}

export function compileRabbitMqTopicPermissions(
  permissions: RabbitMqTopicPermissions | undefined,
): CompiledRabbitMqTopicPermissions | undefined {
  if (permissions === undefined) {
    return undefined;
  }
  if (typeof permissions !== "object" || permissions === null || Array.isArray(permissions)) {
    throw new TypeError("topicPermissions must be a record of users and virtual hosts");
  }

  const compiledUsers = new Map<
    string,
    ReadonlyMap<string, ReadonlyMap<string, CompiledTopicResourcePermissions>>
  >();
  for (const [username, virtualHosts] of Object.entries(permissions)) {
    if (typeof virtualHosts !== "object" || virtualHosts === null || Array.isArray(virtualHosts)) {
      throw new TypeError("topicPermissions for user " + username + " must be a record of virtual hosts");
    }
    const compiledVirtualHosts = new Map<string, ReadonlyMap<string, CompiledTopicResourcePermissions>>();
    for (const [virtualHost, exchanges] of Object.entries(virtualHosts)) {
      if (typeof exchanges !== "object" || exchanges === null || Array.isArray(exchanges)) {
        throw new TypeError(
          "topicPermissions for user " + username + " in virtual host " + virtualHost + " must be a record",
        );
      }
      const compiledExchanges = new Map<string, CompiledTopicResourcePermissions>();
      for (const [exchange, patterns] of Object.entries(exchanges)) {
        if (typeof patterns !== "object" || patterns === null || Array.isArray(patterns)) {
          throw new TypeError(
            "topicPermissions for user " + username + " in virtual host " + virtualHost
              + " for exchange " + exchange + " must be a record",
          );
        }
        compiledExchanges.set(exchange, {
          write: compileTopicPattern(patterns.write, username, virtualHost, exchange, "write"),
          read: compileTopicPattern(patterns.read, username, virtualHost, exchange, "read"),
        });
      }
      compiledVirtualHosts.set(virtualHost, compiledExchanges);
    }
    compiledUsers.set(username, compiledVirtualHosts);
  }
  return compiledUsers;
}

function compilePattern(
  pattern: unknown,
  username: string,
  virtualHost: string,
  permission: keyof CompiledResourcePermissions,
): RegExp {
  if (typeof pattern !== "string") {
    throw new TypeError(
      "permissions for user " + username + " in virtual host " + virtualHost
        + " require a " + permission + " pattern",
    );
  }
  try {
    return pattern.length === 0 ? /^$/ : new RegExp(pattern);
  } catch (error) {
    throw new RangeError(
      "permissions for user " + username + " in virtual host " + virtualHost
        + " have an invalid " + permission + " pattern",
      { cause: error },
    );
  }
}

function compileTopicPattern(
  pattern: unknown,
  username: string,
  virtualHost: string,
  exchange: string,
  permission: keyof CompiledTopicResourcePermissions,
): RegExp {
  if (typeof pattern !== "string") {
    throw new TypeError(
      "topicPermissions for user " + username + " in virtual host " + virtualHost
        + " for exchange " + exchange + " require a " + permission + " pattern",
    );
  }
  const expandedPattern = pattern.length === 0
    ? "^$"
    : pattern
      .replaceAll("{username}", () => username)
      .replaceAll("{vhost}", () => virtualHost);
  try {
    return new RegExp(expandedPattern);
  } catch (error) {
    throw new RangeError(
      "topicPermissions for user " + username + " in virtual host " + virtualHost
        + " for exchange " + exchange + " have an invalid " + permission + " pattern",
      { cause: error },
    );
  }
}
