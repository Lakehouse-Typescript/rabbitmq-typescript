import assert from 'node:assert/strict';
import { modulusHashForRoutingKeys } from '../src/broker/modulus-hash.ts';
import { jumpConsistentHash } from '../src/broker/consistent-hash.ts';

const key = modulusHashForRoutingKeys(['events']);
assert.equal(key, 67601095);
assert.equal(jumpConsistentHash(key, 8), 3);
assert.equal(jumpConsistentHash(key, 1), 0);
