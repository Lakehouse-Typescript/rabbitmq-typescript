import type {
  RabbitMqResourcePermissions,
  RabbitMqTopicResourcePermissions,
} from "./permissions.js";

export interface RabbitMqAuthenticationRequest {
  readonly username: string;
  readonly secret: string;
  readonly remoteAddress?: string;
  readonly mechanism?: RabbitMqAuthenticationMechanism;
}

export type RabbitMqAuthenticationMechanism = "PLAIN" | "AMQPLAIN" | "ANONYMOUS" | "EXTERNAL";

export interface RabbitMqExternalAuthenticationOptions {
  readonly usernameFrom: "distinguishedName" | "commonName" | "subjectAltName";
  readonly subjectAltNameType?: "dns" | "ip" | "email" | "uri";
  readonly subjectAltNameIndex?: number;
}

export interface RabbitMqAuthenticatedUser {
  readonly username: string;
  readonly permissions?: Readonly<Record<string, RabbitMqResourcePermissions>>;
  readonly topicPermissions?: Readonly<
    Record<string, Readonly<Record<string, RabbitMqTopicResourcePermissions>>>
  >;
  readonly tags?: readonly string[];
  readonly expiresAt?: number;
  readonly state?: unknown;
}

export interface RabbitMqAuthenticationProvider {
  authenticate(
    request: RabbitMqAuthenticationRequest,
  ): RabbitMqAuthenticatedUser | undefined | Promise<RabbitMqAuthenticatedUser | undefined>;
  updateSecret?(
    user: RabbitMqAuthenticatedUser,
    newSecret: Uint8Array,
    reason: string,
    request: Omit<RabbitMqAuthenticationRequest, "secret">,
  ): RabbitMqAuthenticatedUser | undefined | Promise<RabbitMqAuthenticatedUser | undefined>;
}
