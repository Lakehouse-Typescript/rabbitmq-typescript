import assert from "node:assert/strict";
import test from "node:test";
import { modulusHashForRoutingKeys } from "../dist/broker/modulus-hash.js";

test("matches RabbitMQ's Erlang phash2 routing-key vectors", () => {
  assert.equal(modulusHashForRoutingKeys([]), 113_427_502);
  assert.equal(modulusHashForRoutingKeys([""]), 38_220_213);
  assert.equal(modulusHashForRoutingKeys(["abc"]), 63_525_141);
  assert.equal(modulusHashForRoutingKeys(["abc", "def"]), 99_693_608);
  assert.equal(modulusHashForRoutingKeys(["def", "abc"]), 68_043_164);
});

test("hashes long routing-key binaries across every tail width and block boundary", () => {
  const vectors = [
    ["1", 99_340_228],
    ["12", 99_144_363],
    ["123", 18_188_433],
    ["1234", 22_748_346],
    ["12345", 116_838_498],
    ["123456", 81_756_790],
    ["1234567", 74_960_396],
    ["12345678", 121_415_802],
    ["123456789", 44_313_835],
    ["1234567890", 17_812_098],
    ["12345678901", 15_814_609],
    ["123456789012", 20_495_571],
    ["1234567890123", 88_338_433],
  ];
  for (const [routingKey, expectedHash] of vectors) {
    assert.equal(modulusHashForRoutingKeys([routingKey]), expectedHash, routingKey);
  }
  assert.equal(modulusHashForRoutingKeys(["abcdefghijklmnopqrstuvwx"]), 24_084_967);
  assert.equal(modulusHashForRoutingKeys(["røuting-key-€"]), 89_784_313);
});
