import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  BrokerOperationError, isBrokerOperationError,
} from 'rabbitmq-typescript/errors';

test('isBrokerOperationError matches the public class and replyCode', () => {
  const error = new BrokerOperationError('Queue missing', 404);
  assert.ok(isBrokerOperationError(error));
  assert.ok(isBrokerOperationError(error, 404));
  assert.ok(isBrokerOperationError(error, -1, 404));
  assert.equal(isBrokerOperationError(error, -1), false);
  assert.equal(isBrokerOperationError({ replyCode: 404 }), false);
  assert.equal(isBrokerOperationError(null), false);
});
