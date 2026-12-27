export class Amqp10ProtocolError extends Error {
  readonly code = 'AMQP10_PROTOCOL_ERROR';

  constructor(message: string) {
    super(message);
    this.name = 'Amqp10ProtocolError';
  }
}

export class AmqpProtocolError extends Error {
  readonly code = 'AMQP_PROTOCOL_ERROR';

  constructor(message: string) {
    super(message);
    this.name = 'AmqpProtocolError';
  }
}

export class RabbitMqStreamProtocolError extends Error {
  readonly code = 'RABBITMQ_STREAM_PROTOCOL_ERROR';

  constructor(message: string) {
    super(message);
    this.name = 'RabbitMqStreamProtocolError';
  }
}

export class MqttProtocolError extends Error {
  readonly code = 'MQTT_PROTOCOL_ERROR';

  constructor(message: string) {
    super(message);
    this.name = 'MqttProtocolError';
  }
}

export class BrokerOperationError extends Error {
  constructor(
    message: string,
    readonly replyCode: number,
  ) {
    super(message);
    this.name = 'BrokerOperationError';
  }
}

export class QuorumQueueStateMachineError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'QuorumQueueStateMachineError';
  }
}

export class RabbitMqRaftGroupError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'RabbitMqRaftGroupError';
  }
}

export class RabbitMqStreamQueueStateMachineError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'RabbitMqStreamQueueStateMachineError';
  }
}

/** Match BrokerOperationError and optionally narrow its replyCode. */
export function isBrokerOperationError<
  Value extends BrokerOperationError['replyCode'],
>(
  error: unknown, code: Value, ...others: Value[]
): error is BrokerOperationError & { readonly replyCode: Value };
export function isBrokerOperationError(
  error: unknown, ...codes: BrokerOperationError['replyCode'][]
): error is BrokerOperationError;
export function isBrokerOperationError(
  error: unknown, ...codes: BrokerOperationError['replyCode'][]
): error is BrokerOperationError {
  return error instanceof BrokerOperationError &&
    (codes.length === 0 || codes.includes(error.replyCode));
}
