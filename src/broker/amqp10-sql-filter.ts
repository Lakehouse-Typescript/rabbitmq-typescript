import { readRabbitMqAmqp10FilterMessage, type RabbitMqAmqp10FilterMessage } from "./amqp10-stream-filter.js";
import type { Amqp10Value } from "../protocol/amqp10/value.js";

const MAX_EXPRESSION_LENGTH = 4_096;
const MAX_TOKENS = 200;
const MAX_LIKE_SUBJECT_BYTES = 4_096;
const UTF8_DECODER = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

type SqlValue = undefined | boolean | string | number | bigint | Buffer | SqlOpaqueValue;

interface SqlOpaqueValue {
  readonly kind: "opaque";
  readonly type: string;
  readonly bytes?: Buffer;
}

interface SqlIdentifier {
  readonly section: "header" | "properties" | "application-properties";
  readonly field: string;
}

interface CompiledLikePattern {
  readonly stateCount: number;
  readonly percentMask: bigint;
  readonly oneMask: bigint;
  readonly literalMasks: ReadonlyMap<string, bigint>;
}

type SqlExpression =
  | { readonly kind: "literal"; readonly value: SqlValue }
  | { readonly kind: "identifier"; readonly identifier: SqlIdentifier }
  | { readonly kind: "utc" }
  | { readonly kind: "unary"; readonly operator: "not" | "+" | "-"; readonly expression: SqlExpression }
  | { readonly kind: "binary"; readonly operator: string; readonly left: SqlExpression; readonly right: SqlExpression }
  | { readonly kind: "in"; readonly expression: SqlExpression; readonly values: readonly SqlExpression[] }
  | { readonly kind: "is-null"; readonly expression: SqlExpression }
  | { readonly kind: "like"; readonly expression: SqlExpression; readonly pattern: CompiledLikePattern };

export interface RabbitMqAmqp10SqlFilter {
  readonly expression: SqlExpression;
}

type SqlToken =
  | { readonly kind: "literal"; readonly value: SqlValue }
  | { readonly kind: "identifier"; readonly identifier: SqlIdentifier }
  | { readonly kind: "function"; readonly name: "UTC" }
  | { readonly kind: "operator"; readonly value: string }
  | { readonly kind: "keyword"; readonly value: string }
  | { readonly kind: "punctuation"; readonly value: string }
  | { readonly kind: "end" };

const RESERVED_WORDS = new Set([
  "and", "or", "not", "like", "in", "is", "null", "escape", "true", "false", "exists",
  "nan", "inf", "lower", "upper", "left", "right", "substring", "utc", "date",
]);

const PROPERTY_FIELDS = new Set([
  "message_id", "user_id", "to", "subject", "reply_to", "correlation_id", "content_type",
  "content_encoding", "absolute_expiry_time", "creation_time", "group_id", "group_sequence",
  "reply_to_group_id",
]);

export function parseRabbitMqAmqp10SqlFilter(value: Amqp10Value): RabbitMqAmqp10SqlFilter | undefined {
  if (
    value.type !== "described"
    || !(value.descriptor.type === "symbol" && value.descriptor.value === "amqp:sql-filter"
      || value.descriptor.type === "ulong" && BigInt(value.descriptor.value) === 0x120n)
    || value.value.type !== "string"
  ) return undefined;

  try {
    const expression = value.value.value;
    if (Array.from(expression).length > MAX_EXPRESSION_LENGTH) return undefined;
    const tokens = tokenizeSqlFilter(expression);
    if (tokens.length - 1 > MAX_TOKENS) return undefined;
    return { expression: new SqlParser(tokens).parse() };
  } catch {
    return undefined;
  }
}

export function matchesRabbitMqAmqp10SqlFilter(
  message: { readonly amqp10Message?: string; readonly contentHeader: string },
  filter: RabbitMqAmqp10SqlFilter,
): boolean {
  const decoded = readRabbitMqAmqp10FilterMessage(message);
  return decoded !== undefined && evaluateSqlExpression(filter.expression, decoded) === true;
}

function tokenizeSqlFilter(input: string): SqlToken[] {
  const chars = Array.from(input);
  const tokens: SqlToken[] = [];
  let index = 0;
  while (index < chars.length) {
    const char = chars[index]!;
    if (isSqlWhitespace(char)) {
      index += 1;
      continue;
    }
    if (char === "'" || char === '"') {
      const result = readSqlString(chars, index, char);
      tokens.push({ kind: "literal", value: result.value });
      index = result.nextIndex;
      continue;
    }
    if (char === "[") {
      const result = readDelimitedIdentifier(chars, index);
      tokens.push({ kind: "identifier", identifier: { section: "application-properties", field: result.value } });
      index = result.nextIndex;
      continue;
    }
    if (isAsciiDigit(char)) {
      const result = readSqlNumber(chars, index);
      tokens.push({ kind: "literal", value: result.value });
      index = result.nextIndex;
      continue;
    }
    if (isAsciiLetter(char)) {
      const result = readSqlIdentifierToken(chars, index);
      tokens.push(result.token);
      index = result.nextIndex;
      continue;
    }

    const twoCharacters = char + (chars[index + 1] ?? "");
    if (["<>", "!=", ">=", "<="].includes(twoCharacters)) {
      tokens.push({ kind: "operator", value: twoCharacters === "!=" ? "<>" : twoCharacters });
      index += 2;
      continue;
    }
    if (["=", ">", "<", "+", "-", "*", "/", "%"].includes(char)) {
      tokens.push({ kind: "operator", value: char });
      index += 1;
      continue;
    }
    if (["(", ")", ","].includes(char)) {
      tokens.push({ kind: "punctuation", value: char });
      index += 1;
      continue;
    }
    throw new Error("Invalid SQL filter character");
  }
  tokens.push({ kind: "end" });
  return tokens;
}

function readSqlString(chars: readonly string[], start: number, quote: string): { value: string; nextIndex: number } {
  const value: string[] = [];
  let index = start + 1;
  while (index < chars.length) {
    if (chars[index] !== quote) {
      value.push(chars[index]!);
      index += 1;
      continue;
    }
    if (chars[index + 1] === quote) {
      value.push(quote);
      index += 2;
      continue;
    }
    return { value: value.join(""), nextIndex: index + 1 };
  }
  throw new Error("Unterminated SQL string");
}

function readDelimitedIdentifier(chars: readonly string[], start: number): { value: string; nextIndex: number } {
  const value: string[] = [];
  let index = start + 1;
  while (index < chars.length) {
    const char = chars[index]!;
    if (char === "[" && chars[index + 1] === "[") {
      value.push("[");
      index += 2;
      continue;
    }
    if (char === "]" && chars[index + 1] === "]") {
      value.push("]");
      index += 2;
      continue;
    }
    if (char === "]") {
      return { value: value.join(""), nextIndex: index + 1 };
    }
    if (isControlCharacter(char)) throw new Error("Invalid SQL identifier");
    value.push(char);
    index += 1;
  }
  throw new Error("Unterminated SQL identifier");
}

function readSqlNumber(chars: readonly string[], start: number): { value: SqlValue; nextIndex: number } {
  if (
    chars[start] === "0"
    && chars[start + 1] === "x"
  ) {
    let end = start + 2;
    while (isUpperHexDigit(chars[end])) end += 1;
    const digits = chars.slice(start + 2, end).join("");
    if (digits.length < 2 || digits.length % 2 !== 0) throw new Error("Invalid SQL binary literal");
    return { value: Buffer.from(digits, "hex"), nextIndex: end };
  }

  let end = start;
  while (isAsciiDigit(chars[end])) end += 1;
  if (chars[end] === "." && isAsciiDigit(chars[end + 1])) {
    end += 1;
    while (isAsciiDigit(chars[end])) end += 1;
    if (chars[end] === "E") {
      let exponentEnd = end + 1;
      if (chars[exponentEnd] === "+" || chars[exponentEnd] === "-") exponentEnd += 1;
      if (isAsciiDigit(chars[exponentEnd])) {
        end = exponentEnd + 1;
        while (isAsciiDigit(chars[end])) end += 1;
      }
    }
    const value = Number(chars.slice(start, end).join(""));
    if (!Number.isFinite(value)) throw new Error("Invalid SQL numeric literal");
    return { value, nextIndex: end };
  }
  return { value: BigInt(chars.slice(start, end).join("")), nextIndex: end };
}

function readSqlIdentifierToken(chars: readonly string[], start: number): { token: SqlToken; nextIndex: number } {
  const sectionEnd = findSectionIdentifierEnd(chars, start);
  if (sectionEnd !== undefined) {
    const value = chars.slice(start, sectionEnd).join("");
    const dotIndex = value.indexOf(".");
    const section = value.slice(0, dotIndex);
    const field = value.slice(dotIndex + 1);
    const identifier = sectionFieldIdentifier(section, field);
    if (identifier === undefined) throw new Error("Unsupported SQL section field");
    return { token: { kind: "identifier", identifier }, nextIndex: sectionEnd };
  }

  let end = start + 1;
  while (isAsciiLetter(chars[end]) || isAsciiDigit(chars[end]) || chars[end] === "_") end += 1;
  const word = chars.slice(start, end).join("");
  switch (word) {
    case "AND":
    case "OR":
    case "NOT":
    case "LIKE":
    case "IN":
    case "IS":
    case "NULL":
    case "ESCAPE":
      return { token: { kind: "keyword", value: word }, nextIndex: end };
    case "TRUE":
      return { token: { kind: "literal", value: true }, nextIndex: end };
    case "FALSE":
      return { token: { kind: "literal", value: false }, nextIndex: end };
    case "UTC":
      return { token: { kind: "function", name: "UTC" }, nextIndex: end };
    default:
      if (RESERVED_WORDS.has(word.toLowerCase())) throw new Error("Unsupported SQL keyword");
      return {
        token: {
          kind: "identifier",
          identifier: { section: "application-properties", field: word },
        },
        nextIndex: end,
      };
  }
}

function findSectionIdentifierEnd(chars: readonly string[], start: number): number | undefined {
  let dotIndex = start;
  while (isAsciiLetter(chars[dotIndex]) || chars[dotIndex] === "_" || chars[dotIndex] === "-") dotIndex += 1;
  if (chars[dotIndex] !== "." || !isAsciiLetter(chars[dotIndex + 1])) return undefined;
  let end = dotIndex + 2;
  while (isAsciiLetter(chars[end]) || isAsciiDigit(chars[end]) || chars[end] === "_") end += 1;
  return end;
}

function sectionFieldIdentifier(section: string, field: string): SqlIdentifier | undefined {
  if (section === "header" || section === "h") {
    return field === "priority"
      ? { section: "header", field }
      : undefined;
  }
  if (section === "properties" || section === "p") {
    return PROPERTY_FIELDS.has(field) ? { section: "properties", field } : undefined;
  }
  if (section === "application_properties" || section === "a") {
    return { section: "application-properties", field };
  }
  return undefined;
}

class SqlParser {
  private index = 0;

  constructor(private readonly tokens: readonly SqlToken[]) {}

  parse(): SqlExpression {
    const expression = this.parseOr();
    if (this.current().kind !== "end") throw new Error("Trailing SQL tokens");
    return expression;
  }

  private parseOr(): SqlExpression {
    let expression = this.parseAnd();
    while (this.isKeyword("OR")) {
      this.advance();
      expression = { kind: "binary", operator: "OR", left: expression, right: this.parseAnd() };
    }
    return expression;
  }

  private parseAnd(): SqlExpression {
    let expression = this.parseNot();
    while (this.isKeyword("AND")) {
      this.advance();
      expression = { kind: "binary", operator: "AND", left: expression, right: this.parseNot() };
    }
    return expression;
  }

  private parseNot(): SqlExpression {
    if (this.isKeyword("NOT")) {
      this.advance();
      return { kind: "unary", operator: "not", expression: this.parseNot() };
    }
    return this.parseComparison();
  }

  private parseComparison(): SqlExpression {
    const left = this.parseAdditive();
    let expression: SqlExpression | undefined;
    const token = this.current();
    if (token.kind === "operator" && ["=", "<>", ">", "<", ">=", "<="].includes(token.value)) {
      this.advance();
      expression = { kind: "binary", operator: token.value, left, right: this.parseAdditive() };
    } else if (this.isKeyword("IS")) {
      if (left.kind !== "identifier") throw new Error("IS NULL requires an identifier");
      this.advance();
      const negate = this.isKeyword("NOT");
      if (negate) this.advance();
      this.expectKeyword("NULL");
      expression = { kind: "is-null", expression: left };
      if (negate) expression = { kind: "unary", operator: "not", expression };
    } else {
      const negate = this.isKeyword("NOT") && (
        this.isKeyword("LIKE", 1) || this.isKeyword("IN", 1)
      );
      if (this.isKeyword("LIKE") || negate && this.isKeyword("LIKE", 1)) {
        if (negate) this.advance();
        this.expectKeyword("LIKE");
        const pattern = this.expectStringLiteral();
        let escape: string | undefined;
        if (this.isKeyword("ESCAPE")) {
          this.advance();
          escape = this.expectStringLiteral();
          if (Array.from(escape).length !== 1) throw new Error("ESCAPE needs one character");
        }
        expression = {
          kind: "like",
          expression: left,
          pattern: compileLikePattern(pattern, escape),
        };
        if (negate) expression = { kind: "unary", operator: "not", expression };
      } else if (this.isKeyword("IN") || negate && this.isKeyword("IN", 1)) {
        if (negate) this.advance();
        this.expectKeyword("IN");
        this.expectPunctuation("(");
        const values = [this.parseAdditive()];
        while (this.isPunctuation(",")) {
          this.advance();
          values.push(this.parseAdditive());
        }
        this.expectPunctuation(")");
        expression = { kind: "in", expression: left, values };
        if (negate) expression = { kind: "unary", operator: "not", expression };
      }
    }

    if (expression !== undefined) {
      const next = this.current();
      if (next.kind === "operator" && ["=", "<>", ">", "<", ">=", "<="].includes(next.value)) {
        throw new Error("SQL comparisons are non-associative");
      }
      if (this.isKeyword("LIKE") || this.isKeyword("IN") || this.isKeyword("IS")) {
        throw new Error("SQL comparisons are non-associative");
      }
      return expression;
    }
    return left;
  }

  private parseAdditive(): SqlExpression {
    let expression = this.parseMultiplicative();
    while (this.isOperator("+") || this.isOperator("-")) {
      const token = this.current();
      const operator = token.kind === "operator" ? token.value : "";
      this.advance();
      expression = { kind: "binary", operator, left: expression, right: this.parseMultiplicative() };
    }
    return expression;
  }

  private parseMultiplicative(): SqlExpression {
    let expression = this.parseUnary();
    while (this.isOperator("*") || this.isOperator("/") || this.isOperator("%")) {
      const token = this.current();
      const operator = token.kind === "operator" ? token.value : "";
      this.advance();
      expression = { kind: "binary", operator, left: expression, right: this.parseUnary() };
    }
    return expression;
  }

  private parseUnary(): SqlExpression {
    if (this.isOperator("+") || this.isOperator("-")) {
      const token = this.current();
      const operator = token.kind === "operator" ? token.value : "";
      this.advance();
      return { kind: "unary", operator: operator as "+" | "-", expression: this.parsePrimary() };
    }
    return this.parsePrimary();
  }

  private parsePrimary(): SqlExpression {
    const token = this.current();
    if (token.kind === "literal") {
      this.advance();
      return { kind: "literal", value: token.value };
    }
    if (token.kind === "identifier") {
      this.advance();
      return { kind: "identifier", identifier: token.identifier };
    }
    if (token.kind === "function") {
      this.advance();
      this.expectPunctuation("(");
      this.expectPunctuation(")");
      return { kind: "utc" };
    }
    if (this.isPunctuation("(")) {
      this.advance();
      const expression = this.parseOr();
      this.expectPunctuation(")");
      return expression;
    }
    throw new Error("Expected SQL expression");
  }

  private expectStringLiteral(): string {
    const token = this.current();
    if (token.kind !== "literal" || typeof token.value !== "string") throw new Error("Expected SQL string literal");
    this.advance();
    return token.value;
  }

  private expectKeyword(value: string): void {
    if (!this.isKeyword(value)) throw new Error("Expected SQL keyword");
    this.advance();
  }

  private expectPunctuation(value: string): void {
    if (!this.isPunctuation(value)) throw new Error("Expected SQL punctuation");
    this.advance();
  }

  private isKeyword(value: string, lookahead = 0): boolean {
    const token = this.tokens[this.index + lookahead];
    return token?.kind === "keyword" && token.value === value;
  }

  private isOperator(value: string): boolean {
    const token = this.current();
    return token.kind === "operator" && token.value === value;
  }

  private isPunctuation(value: string): boolean {
    const token = this.current();
    return token.kind === "punctuation" && token.value === value;
  }

  private current(): SqlToken {
    return this.tokens[this.index] ?? { kind: "end" };
  }

  private advance(): void {
    this.index += 1;
  }
}

function compileLikePattern(pattern: string, escape: string | undefined): CompiledLikePattern {
  const chars = Array.from(pattern);
  const tokens: Array<{ readonly kind: "percent" | "one" | "literal"; readonly value?: string }> = [];
  for (let index = 0; index < chars.length; index += 1) {
    const char = chars[index]!;
    if (escape !== undefined && char === escape) {
      const escaped = chars[index + 1];
      if (escaped === undefined) throw new Error("Escape character at end of LIKE pattern");
      if (isControlCharacter(escaped)) throw new Error("Control character in LIKE pattern");
      tokens.push({ kind: "literal", value: escaped });
      index += 1;
    } else if (char === "%") {
      if (tokens.at(-1)?.kind !== "percent") tokens.push({ kind: "percent" });
    } else if (char === "_") {
      tokens.push({ kind: "one" });
    } else {
      if (isControlCharacter(char)) throw new Error("Control character in LIKE pattern");
      tokens.push({ kind: "literal", value: char });
    }
  }

  let percentMask = 0n;
  let oneMask = 0n;
  const literalMasks = new Map<string, bigint>();
  tokens.forEach((token, index) => {
    const bit = 1n << BigInt(index);
    if (token.kind === "percent") percentMask |= bit;
    else if (token.kind === "one") oneMask |= bit;
    else if (token.value !== undefined) literalMasks.set(token.value, (literalMasks.get(token.value) ?? 0n) | bit);
  });
  return { stateCount: tokens.length, percentMask, oneMask, literalMasks };
}

function evaluateSqlExpression(expression: SqlExpression, message: RabbitMqAmqp10FilterMessage): SqlValue {
  if (expression.kind === "literal") return expression.value;
  if (expression.kind === "identifier") return readSqlIdentifier(expression.identifier, message);
  if (expression.kind === "utc") return BigInt(Date.now());
  if (expression.kind === "is-null") return evaluateSqlExpression(expression.expression, message) === undefined;
  if (expression.kind === "like") {
    const subject = evaluateSqlExpression(expression.expression, message);
    if (typeof subject === "string") return matchesLike(subject, expression.pattern);
    if (Buffer.isBuffer(subject)) {
      try {
        return matchesLike(UTF8_DECODER.decode(subject), expression.pattern);
      } catch {
        return undefined;
      }
    }
    return undefined;
  }
  if (expression.kind === "in") {
    const subject = evaluateSqlExpression(expression.expression, message);
    if (subject === undefined) return undefined;
    return expression.values.some((candidate) => sqlValuesEqual(subject, evaluateSqlExpression(candidate, message)));
  }
  if (expression.kind === "unary") {
    const value = evaluateSqlExpression(expression.expression, message);
    if (expression.operator === "not") return value === true ? false : value === false ? true : undefined;
    if (!isNumericSqlValue(value)) return undefined;
    return expression.operator === "+" ? value : -value;
  }

  const left = evaluateSqlExpression(expression.left, message);
  if (expression.operator === "AND") {
    if (left === false) return false;
    const right = evaluateSqlExpression(expression.right, message);
    if (right === false) return false;
    return left === true && right === true ? true : undefined;
  }
  if (expression.operator === "OR") {
    if (left === true) return true;
    const right = evaluateSqlExpression(expression.right, message);
    if (right === true) return true;
    return left === false && right === false ? false : undefined;
  }
  const right = evaluateSqlExpression(expression.right, message);
  if (["=", "<>", ">", "<", ">=", "<="].includes(expression.operator)) {
    if (left === undefined || right === undefined) return undefined;
    const equal = sqlValuesEqual(left, right);
    if (expression.operator === "=") return equal;
    if (expression.operator === "<>") return !equal;
    const ordering = sqlValueOrdering(left, right);
    if (ordering === undefined) return false;
    switch (expression.operator) {
      case ">": return ordering > 0;
      case "<": return ordering < 0;
      case ">=": return ordering >= 0;
      case "<=": return ordering <= 0;
      default: return false;
    }
  }
  if (!isNumericSqlValue(left) || !isNumericSqlValue(right)) return undefined;
  if (expression.operator === "%") {
    return typeof left === "bigint" && typeof right === "bigint" && right !== 0n ? left % right : undefined;
  }
  if (expression.operator === "/") {
    const leftNumber = Number(left);
    const rightNumber = Number(right);
    if (rightNumber === 0 || !Number.isFinite(leftNumber / rightNumber)) return undefined;
    return leftNumber / rightNumber;
  }
  if (typeof left === "bigint" && typeof right === "bigint") {
    if (expression.operator === "+") return left + right;
    if (expression.operator === "-") return left - right;
    return left * right;
  }
  const leftNumber = Number(left);
  const rightNumber = Number(right);
  const result = expression.operator === "+"
    ? leftNumber + rightNumber
    : expression.operator === "-"
      ? leftNumber - rightNumber
      : leftNumber * rightNumber;
  return Number.isFinite(result) ? result : undefined;
}

function readSqlIdentifier(identifier: SqlIdentifier, message: RabbitMqAmqp10FilterMessage): SqlValue {
  if (identifier.section === "application-properties") {
    const entry = message.applicationProperties?.find(([key]) => key.type === "string" && key.value === identifier.field);
    return entry === undefined ? undefined : amqp10ValueToSqlValue(entry[1]);
  }
  if (identifier.section === "header") {
    const value = message.header?.[1];
    if (value === undefined || value.type === "null") {
      return 4n;
    }
    return amqp10ValueToSqlValue(value);
  }
  const index = sqlPropertyIndex(identifier.field);
  if (index === undefined) return undefined;
  const value = message.properties?.[index];
  return value === undefined || value.type === "null" ? undefined : amqp10ValueToSqlValue(value);
}

function sqlPropertyIndex(field: string): number | undefined {
  switch (field) {
    case "message_id": return 0;
    case "user_id": return 1;
    case "to": return 2;
    case "subject": return 3;
    case "reply_to": return 4;
    case "correlation_id": return 5;
    case "content_type": return 6;
    case "content_encoding": return 7;
    case "absolute_expiry_time": return 8;
    case "creation_time": return 9;
    case "group_id": return 10;
    case "group_sequence": return 11;
    case "reply_to_group_id": return 12;
    default: return undefined;
  }
}

function amqp10ValueToSqlValue(value: Amqp10Value): SqlValue {
  switch (value.type) {
    case "null": return undefined;
    case "boolean": return value.value;
    case "ubyte":
    case "byte":
    case "ushort":
    case "short":
    case "uint":
    case "int":
    case "ulong":
    case "long": return BigInt(value.value);
    case "timestamp": return value.value;
    case "float":
    case "double": return value.value;
    case "char": return BigInt(value.value);
    case "string":
    case "symbol": return value.value;
    case "binary": return Buffer.from(value.value);
    case "uuid":
    case "decimal32":
    case "decimal64":
    case "decimal128": return Buffer.from(value.value);
    case "list":
    case "map":
    case "array":
    case "described": return { kind: "opaque", type: value.type };
  }
}

function sqlValuesEqual(left: SqlValue, right: SqlValue): boolean {
  if (left === undefined || right === undefined) return left === right;
  if (isNumericSqlValue(left) && isNumericSqlValue(right)) return compareNumericSqlValues(left, right) === 0;
  if (Buffer.isBuffer(left) && Buffer.isBuffer(right)) return left.equals(right);
  if (typeof left === "object" || typeof right === "object") {
    if (
      typeof left === "object" && left !== null && "kind" in left
      && typeof right === "object" && right !== null && "kind" in right
      && left.type === right.type
      && left.bytes !== undefined && right.bytes !== undefined
    ) return left.bytes.equals(right.bytes);
    return false;
  }
  return typeof left === typeof right && left === right;
}

function sqlValueOrdering(left: SqlValue, right: SqlValue): number | undefined {
  if (isNumericSqlValue(left) && isNumericSqlValue(right)) return compareNumericSqlValues(left, right);
  if (typeof left === "string" && typeof right === "string") {
    return Math.sign(Buffer.compare(Buffer.from(left, "utf8"), Buffer.from(right, "utf8")));
  }
  if (Buffer.isBuffer(left) && Buffer.isBuffer(right)) return Math.sign(Buffer.compare(left, right));
  return undefined;
}

function compareNumericSqlValues(left: number | bigint, right: number | bigint): number | undefined {
  if (typeof left === "bigint" && typeof right === "bigint") return left < right ? -1 : left > right ? 1 : 0;
  if (typeof left === "number" && typeof right === "number") {
    return Number.isNaN(left) || Number.isNaN(right) ? undefined : left < right ? -1 : left > right ? 1 : 0;
  }
  if (typeof left === "bigint") return compareBigIntToNumber(left, right as number);
  const reverse = compareBigIntToNumber(right as bigint, left);
  return reverse === undefined ? undefined : -reverse;
}

function compareBigIntToNumber(integer: bigint, floating: number): number | undefined {
  if (Number.isNaN(floating)) return undefined;
  if (floating === Number.POSITIVE_INFINITY) return -1;
  if (floating === Number.NEGATIVE_INFINITY) return 1;
  if (Number.isInteger(floating)) {
    const other = BigInt(floating);
    return integer < other ? -1 : integer > other ? 1 : 0;
  }
  const floor = BigInt(Math.floor(floating));
  if (integer < floor) return -1;
  if (integer > floor) return 1;
  return -1;
}

function isNumericSqlValue(value: SqlValue): value is number | bigint {
  return typeof value === "number" || typeof value === "bigint";
}

function matchesLike(subject: string, pattern: CompiledLikePattern): boolean | undefined {
  if (Buffer.byteLength(subject, "utf8") > MAX_LIKE_SUBJECT_BYTES) return undefined;
  const chars = Array.from(subject);
  let active = applyLikeEpsilonClosure(1n, pattern.percentMask);
  for (const char of chars) {
    const matchingStates = pattern.oneMask | (pattern.literalMasks.get(char) ?? 0n);
    active = (active & pattern.percentMask) | ((active & matchingStates) << 1n);
    active = applyLikeEpsilonClosure(active, pattern.percentMask);
    if (active === 0n) return false;
  }
  const acceptingState = 1n << BigInt(pattern.stateCount);
  return (active & acceptingState) !== 0n;
}

function applyLikeEpsilonClosure(states: bigint, percentMask: bigint): bigint {
  return states | ((states & percentMask) << 1n);
}

function isSqlWhitespace(char: string): boolean {
  return char === " " || char === "\t" || char === "\f" || char === "\n" || char === "\r";
}

function isAsciiDigit(value: string | undefined): boolean {
  return value !== undefined && value >= "0" && value <= "9";
}

function isUpperHexDigit(value: string | undefined): boolean {
  return isAsciiDigit(value) || value !== undefined && value >= "A" && value <= "F";
}

function isAsciiLetter(value: string | undefined): boolean {
  return value !== undefined && (value >= "A" && value <= "Z" || value >= "a" && value <= "z");
}

function isControlCharacter(value: string): boolean {
  const codePoint = value.codePointAt(0) ?? 0;
  return codePoint < 32 || codePoint === 127;
}
