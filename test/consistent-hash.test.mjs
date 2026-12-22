import assert from "node:assert/strict";
import test from "node:test";
import { erlangPhash2, jumpConsistentHash } from "../dist/broker/consistent-hash.js";

const atom = (name) => ({ kind: "atom", name });
const binary = (value) => ({ kind: "binary", value: Buffer.from(value) });
const list = (value) => ({ kind: "list", value });
const tuple = (value) => ({ kind: "tuple", value });

test("matches Erlang OTP phash2 values for consistent-hash inputs", () => {
  const vectors = [
    [0, 88_723_725],
    [1, 2_614_250],
    [-1, 44_071_773],
    [134_217_727, 112_602_999],
    [134_217_728, 12_354_923],
    [-134_217_728, 69_672_967],
    [-134_217_729, 76_739_502],
    [1_234_567_890_123n, 127_968_625],
    [-1_234_567_890_123n, 34_600_000],
    [{ kind: "float", value: 1.5 }, 10_380_315],
    [{ kind: "float", value: -0 }, 20_875_736],
    [true, 506_293],
    [false, 7_111_573],
    [atom("undefined"), 45_914_356],
    [list([]), 113_427_502],
    [list([1]), 84_609_158],
    [list([1, 2, 3, 4]), 90_049_352],
    [list([binary("abc")]), 63_525_141],
    [tuple([atom("longstr"), binary("abc")]), 101_716_503],
    [
      {
        kind: "map",
        value: [[binary("a"), 1], [binary("b"), binary("x")]],
      },
      42_144_458,
    ],
  ];

  for (const [term, expected] of vectors) {
    assert.equal(erlangPhash2(term), expected);
  }
});

test("matches Erlang OTP jump consistent-hash bucket selections", () => {
  const keys = [0, 1, 42, 98_228_475];
  const expected = [
    [0, 0, 0, 3, 4],
    [0, 0, 2, 3, 3],
    [0, 1, 1, 3, 6],
    [0, 1, 1, 1, 5],
  ];
  for (let keyIndex = 0; keyIndex < keys.length; keyIndex += 1) {
    const key = keys[keyIndex];
    assert.ok(key !== undefined);
    for (let bucketIndex = 0; bucketIndex < [1, 2, 3, 4, 10].length; bucketIndex += 1) {
      const bucketCount = [1, 2, 3, 4, 10][bucketIndex];
      const expectedBucket = expected[keyIndex]?.[bucketIndex];
      assert.ok(bucketCount !== undefined && expectedBucket !== undefined);
      assert.equal(jumpConsistentHash(key, bucketCount), expectedBucket);
    }
  }
});

test("matches Erlang OTP binary hash values across block boundaries", () => {
  const expected = [
    13_708_901, 76_691_218, 114_275_383, 6_479_071, 39_890_977, 81_915_243,
    127_833_548, 7_299_836, 85_689_312, 46_387_738, 65_679_650, 21_612_627,
    103_762_329, 92_101_820, 13_250_511, 22_466_397, 92_498_852, 104_736_497,
    96_951_099, 68_362_135, 9_860_273, 73_124_846, 106_173_674, 3_885_157,
    47_816_058, 10_118_065, 107_342_323, 20_003_320, 96_629_221, 3_392_495,
    48_113_892, 4_536_047, 86_885_294, 92_053_785, 62_003_744, 14_579_101,
    7_815_209, 69_848_252, 26_957_153, 94_048_030, 119_442_385,
  ];
  for (let length = 0; length < expected.length; length += 1) {
    const value = Buffer.from(Array.from({ length }, (_, index) => index + 1));
    assert.equal(erlangPhash2(binary(value)), expected[length], String(length));
  }
});

test("adding one bucket preserves existing assignments or selects the new bucket", () => {
  for (let key = 0; key < 500; key += 1) {
    const previous = jumpConsistentHash(key, 12);
    const expanded = jumpConsistentHash(key, 13);
    assert.ok(expanded === previous || expanded === 12);
  }
});
