const HASH_RANGE = 0x0800_0000;
const UINT64_MASK = 0xffff_ffff_ffff_ffffn;
const HCONST = 0x9e37_79b9;
const HCONST_2 = 0x3c6e_f372;
const HCONST_3 = 0xdaa6_6d2b;
const HCONST_4 = 0x78dd_e6e4;
const HCONST_9 = 0x8ff3_4781;
const HCONST_10 = 0x2e2a_c13a;
const HCONST_11 = 0xcc62_3af3;
const HCONST_12 = 0x6a99_b4ac;
const HCONST_13 = 0x08d1_2e65;
const HCONST_16 = 0xe377_9b90;
const HCONST_19 = 0xbe1e_08bb;
const NIL_HASH = 3_468_870_702;

export type ErlangHashTerm =
  | { readonly kind: "atom"; readonly name: string }
  | { readonly kind: "binary"; readonly value: Uint8Array }
  | { readonly kind: "float"; readonly value: number }
  | { readonly kind: "list"; readonly value: readonly ErlangHashTerm[] }
  | { readonly kind: "tuple"; readonly value: readonly ErlangHashTerm[] }
  | { readonly kind: "map"; readonly value: readonly (readonly [ErlangHashTerm, ErlangHashTerm])[] }
  | boolean
  | number
  | bigint;

export function erlangPhash2(term: ErlangHashTerm): number {
  return hashTerm(term, 0) & (HASH_RANGE - 1);
}

export function erlangPhash2Range32(term: ErlangHashTerm): number {
  return hashTerm(term, 0) >>> 0;
}

export function jumpConsistentHash(key: number, bucketCount: number): number {
  if (!Number.isSafeInteger(bucketCount) || bucketCount < 1) {
    throw new RangeError("bucketCount must be a positive safe integer");
  }
  if (!Number.isSafeInteger(key) || key < 0 || key >= HASH_RANGE) {
    throw new RangeError("key must be an Erlang phash2 value");
  }
  if (bucketCount === 1) {
    return 0;
  }

  const random = new ErlangExs1024(key);
  let bucket = -1;
  let next = 0;
  while (next < bucketCount) {
    bucket = next;
    const value = random.uniform();
    if (value === 0) {
      throw new RangeError("Erlang jump hashing produced a zero random value");
    }
    next = Math.trunc((bucket + 1) / value);
  }
  return bucket;
}

function hashTerm(term: ErlangHashTerm, previousHash: number): number {
  if (typeof term === "boolean") {
    return hashTerm({ kind: "atom", name: term ? "true" : "false" }, previousHash);
  }
  if (typeof term === "number" || typeof term === "bigint") {
    return hashInteger(term, previousHash);
  }
  switch (term.kind) {
    case "atom":
      return previousHash === 0
        ? erlangAtomHash(term.name)
        : hashUint32(erlangAtomHash(term.name), HCONST_3, previousHash);
    case "binary":
      return hashBinary(Buffer.from(term.value), (HCONST_13 + previousHash) >>> 0);
    case "float": {
      const value = Buffer.allocUnsafe(8);
      value.writeDoubleLE(Object.is(term.value, -0) ? 0 : term.value);
      return hashUint32Pair(value.readUInt32LE(4), value.readUInt32LE(0), HCONST_12, previousHash);
    }
    case "list":
      return hashList(term.value, previousHash);
    case "tuple": {
      let hash = hashUint32(term.value.length, HCONST_9, previousHash);
      for (const item of term.value) {
        hash = hashTerm(item, hash);
      }
      return hash;
    }
    case "map": {
      const initialHash = hashUint32(term.value.length, HCONST_16, previousHash);
      let pairHash = 0;
      for (const [key, value] of term.value) {
        const entryHash = hashTerm(value, hashTerm(key, 0));
        pairHash = (pairHash ^ entryHash) >>> 0;
      }
      return hashUint32(pairHash, HCONST_19, initialHash);
    }
  }
}

function hashInteger(value: number | bigint, previousHash: number): number {
  const integer = typeof value === "bigint" ? value : BigInt(value);
  const smallMinimum = -(1n << 27n);
  const smallMaximum = (1n << 27n) - 1n;
  if (integer >= smallMinimum && integer <= smallMaximum) {
    let hash = previousHash;
    if (integer < 0n) {
      hash = hashUint32(Number(-integer), HCONST, hash);
    }
    return hashUint32(Number(integer) >>> 0, HCONST, hash);
  }

  const magnitude = integer < 0n ? -integer : integer;
  const low = Number(magnitude & 0xffff_ffffn);
  const high = Number((magnitude >> 32n) & 0xffff_ffffn);
  return hashUint32Pair(low, high, integer < 0n ? HCONST_10 : HCONST_11, previousHash);
}

function hashList(values: readonly ErlangHashTerm[], previousHash: number): number {
  let hash = previousHash;
  let index = 0;
  let packed = 0;
  let packedBytes = 0;

  while (index < values.length) {
    const byte = listByte(values[index]!);
    if (byte === undefined) {
      break;
    }
    packed = ((packed << 8) | byte) >>> 0;
    packedBytes += 1;
    index += 1;
    if (packedBytes === 4) {
      hash = hashUint32(packed, HCONST_4, hash);
      packed = 0;
      packedBytes = 0;
    }
  }
  if (packedBytes > 0) {
    hash = hashUint32(packed, HCONST_4, hash);
  }
  for (; index < values.length; index += 1) {
    hash = hashTerm(values[index]!, hash);
  }
  return hashNil(hash);
}

function listByte(term: ErlangHashTerm): number | undefined {
  if (typeof term === "bigint") {
    return term >= 0n && term <= 255n ? Number(term) : undefined;
  }
  if (typeof term === "number") {
    return Number.isInteger(term) && term >= 0 && term <= 255 ? term : undefined;
  }
  return undefined;
}

function hashNil(previousHash: number): number {
  return previousHash === 0
    ? NIL_HASH
    : hashUint32(2, HCONST_2, previousHash);
}

function hashUint32(value: number, constant: number, previousHash: number): number {
  return hashUint32Pair(value, 0, constant, previousHash);
}

function hashUint32Pair(first: number, second: number, constant: number, previousHash: number): number {
  return mix(
    (constant + (first >>> 0)) >>> 0,
    constant >>> 0,
    previousHash >>> 0,
    second,
  );
}

function mix(aValue: number, bValue: number, cValue: number, secondValue = 0): number {
  let a = aValue >>> 0;
  let b = (bValue + (secondValue >>> 0)) >>> 0;
  let c = cValue >>> 0;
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

function hashBinary(bytes: Buffer, initialHash: number): number {
  if (bytes.byteLength === 0) {
    return initialHash >>> 0;
  }
  let a = HCONST;
  let b = HCONST;
  let c = initialHash >>> 0;
  let offset = 0;
  while (offset + 12 <= bytes.byteLength) {
    a = (a + bytes.readUInt32LE(offset)) >>> 0;
    b = (b + bytes.readUInt32LE(offset + 4)) >>> 0;
    c = (c + bytes.readUInt32LE(offset + 8)) >>> 0;
    [a, b, c] = mixTriple(a, b, c);
    offset += 12;
  }
  c = (c + bytes.byteLength) >>> 0;
  for (let index = offset; index < bytes.byteLength; index += 1) {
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
  return mixTriple(a, b, c)[2];
}

function mixTriple(aValue: number, bValue: number, cValue: number): [number, number, number] {
  let a = aValue >>> 0;
  let b = bValue >>> 0;
  let c = cValue >>> 0;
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
  c = (c ^ (b >>> 15)) >>> 0;
  return [a, b, c];
}

function erlangAtomHash(name: string): number {
  let hash = 0;
  for (const byte of Buffer.from(name, "utf8")) {
    hash = ((hash << 4) + byte) >>> 0;
    const highBits = hash & 0xf000_0000;
    if (highBits !== 0) {
      hash = (hash ^ (highBits >>> 24) ^ highBits) >>> 0;
    }
  }
  return hash;
}

class ErlangExs1024 {
  private readonly state: bigint[];
  private index = 0;

  constructor(key: number) {
    const mask21 = (1 << 21) - 1;
    const b1 = (((key & mask21) + 1) * 2_097_131) & mask21;
    const b2 = (((key & mask21) + 1) * 2_097_133) & mask21;
    const b3 = (((key & mask21) + 1) * 2_097_143) & mask21;
    let seed = (BigInt(b1) << 43n) | (BigInt(b2) << 22n) | (BigInt(b3) << 1n) | 1n;
    const state: bigint[] = [];
    for (let i = 0; i < 16; i += 1) {
      const next = this.exs64Next(seed);
      seed = next.state;
      state.unshift(next.value);
    }
    this.state = state;
  }

  uniform(): number {
    const first = this.state[this.index]!;
    const secondIndex = (this.index + 1) & 15;
    const second = this.state[secondIndex]!;
    let s11 = (second ^ ((second << 31n) & UINT64_MASK)) & UINT64_MASK;
    s11 = (s11 ^ (s11 >> 11n)) & UINT64_MASK;
    const s01 = (first ^ (first >> 30n)) & UINT64_MASK;
    const nextState = (s01 ^ s11) & UINT64_MASK;
    const value = (nextState * 1_181_783_497_276_652_981n) & UINT64_MASK;
    this.state[secondIndex] = nextState;
    this.index = secondIndex;
    return Number(value) / 18_446_744_073_709_551_616;
  }

  private exs64Next(value: bigint): { readonly value: bigint; readonly state: bigint } {
    let next = value ^ (value >> 12n);
    next = next ^ ((next << 25n) & UINT64_MASK);
    next = next ^ (next >> 27n);
    next &= UINT64_MASK;
    return {
      value: (next * 2_685_821_657_736_338_717n) & UINT64_MASK,
      state: next,
    };
  }
}
