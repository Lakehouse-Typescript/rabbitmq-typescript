/** RabbitMQ release whose behaviour the broker follows, as reported to clients. */
export const RABBITMQ_COMPATIBILITY_VERSION = "4.4.2";

export interface RabbitMqServerIdentity {
  readonly nodeName: string;
  readonly clusterName: string;
}

/**
 * Properties announced while a connection opens. Clients read `version` to decide
 * which protocol features they can use, so it carries the compatible RabbitMQ release.
 */
export function rabbitMqServerProperties(
  identity: RabbitMqServerIdentity,
): readonly (readonly [string, string])[] {
  return [
    ["product", "rabbitmq-typescript"],
    ["version", RABBITMQ_COMPATIBILITY_VERSION],
    ["platform", "Node.js " + process.versions.node],
    ["cluster_name", identity.clusterName],
    ["node", identity.nodeName],
  ];
}
