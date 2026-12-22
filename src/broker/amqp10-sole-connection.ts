export type RabbitMqAmqp10SoleConnectionPolicy = "refuse-connection" | "close-existing";

export interface RabbitMqAmqp10SoleConnectionOwner {
  readonly connectionId: string;
  readonly nodeId: string;
  readonly username: string;
}

export interface RabbitMqAmqp10SoleConnectionProbe {
  readonly connectionId: string;
  readonly containerId: string;
  readonly username: string;
  readonly virtualHost: string;
}
