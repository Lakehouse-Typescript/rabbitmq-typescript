const PHASH2_RANGE = 0x0800_0000;
const HCONST = 0x9e37_79b9;
const HCONST_2 = 0x3c6e_f372;
const HCONST_13 = 0x08d1_2e65;

export function modulusHashForRoutingKeys(routingKeys: readonly string[]): number {
  let hash = 0;
  for (const routingKey of routingKeys) {
    const initval = (HCONST_13 + hash) >>> 0;
    const bytes = Buffer.from(routingKey, "utf8");
    hash = bytes.length === 0 ? initval : hashBinary(bytes, initval);
  }
  if (hash === 0) {
    hash = 3_468_870_702;
  } else {
    hash = mix((HCONST_2 + 2) >>> 0, HCONST_2, hash);
  }
  return hash & (PHASH2_RANGE - 1);
}

function hashBinary(bytes: Buffer, initval: number): number {
  let a = HCONST;
  let b = HCONST;
  let c = initval;
  let offset = 0;
  while (offset + 12 <= bytes.length) {
    a = (a + bytes.readUInt32LE(offset)) >>> 0;
    b = (b + bytes.readUInt32LE(offset + 4)) >>> 0;
    c = (c + bytes.readUInt32LE(offset + 8)) >>> 0;
    c = mix(a, b, c);
    offset += 12;
  }

  c = (c + bytes.length) >>> 0;
  for (let index = offset; index < bytes.length; index += 1) {
    const value = bytes[index] ?? 0;
    const withinWord = index - offset;
    if (withinWord < 4) {
      a = (a + (value << (withinWord * 8))) >>> 0;
    } else if (withinWord < 8) {
      b = (b + (value << ((withinWord - 4) * 8))) >>> 0;
    } else {
      c = (c + (value << ((withinWord - 7) * 8))) >>> 0;
    }
  }
  return mix(a, b, c);
}

function mix(a: number, b: number, c: number): number {
  a = (a - b - c) >>> 0;
  a = (a ^ (c >>> 13)) >>> 0;
  b = (b - c - a) >>> 0;
  b = (b ^ (a << 8)) >>> 0;
  c = (c - a - b) >>> 0;
  c = (c ^ (b >>> 13)) >>> 0;
  a = (a - b - c) >>> 0;
  a = (a ^ (c >>> 12)) >>> 0;
  b = (b - c - a) >>> 0;
  b = (b ^ (a << 16)) >>> 0;
  c = (c - a - b) >>> 0;
  c = (c ^ (b >>> 5)) >>> 0;
  a = (a - b - c) >>> 0;
  a = (a ^ (c >>> 3)) >>> 0;
  b = (b - c - a) >>> 0;
  b = (b ^ (a << 10)) >>> 0;
  c = (c - a - b) >>> 0;
  return (c ^ (b >>> 15)) >>> 0;
}
