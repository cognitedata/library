export type RuleExpr =
  | { kind: "literal"; value: string | number | boolean }
  | { kind: "ident"; name: string }
  | { kind: "unary"; op: "not"; expr: RuleExpr }
  | { kind: "binary"; op: string; left: RuleExpr; right: RuleExpr }
  | { kind: "call"; name: string; args: RuleExpr[] };

type Token =
  | { type: "number"; value: number }
  | { type: "string"; value: string }
  | { type: "ident"; value: string }
  | { type: "op"; value: string }
  | { type: "lparen" }
  | { type: "rparen" }
  | { type: "comma" }
  | { type: "eof" };

const KEYWORDS = new Set(["and", "or", "not"]);

function tokenize(input: string): Token[] {
  const tokens: Token[] = [];
  let i = 0;

  while (i < input.length) {
    const ch = input[i];
    if (/\s/.test(ch)) {
      i += 1;
      continue;
    }

    if (ch === "(") {
      tokens.push({ type: "lparen" });
      i += 1;
      continue;
    }
    if (ch === ")") {
      tokens.push({ type: "rparen" });
      i += 1;
      continue;
    }
    if (ch === ",") {
      tokens.push({ type: "comma" });
      i += 1;
      continue;
    }

    if (ch === '"' || ch === "'") {
      const quote = ch;
      i += 1;
      let value = "";
      while (i < input.length && input[i] !== quote) {
        if (quote === '"' && input[i] === "\\" && i + 1 < input.length) {
          value += input[i + 1];
          i += 2;
          continue;
        }
        value += input[i];
        i += 1;
      }
      if (i >= input.length) {
        throw new Error("Unterminated string in rule expression");
      }
      i += 1;
      tokens.push({ type: "string", value });
      continue;
    }

    if (ch === "[") {
      i += 1;
      let value = "";
      while (i < input.length && input[i] !== "]") {
        value += input[i];
        i += 1;
      }
      if (i >= input.length) {
        throw new Error("Unterminated bracketed identifier in rule expression");
      }
      i += 1;
      tokens.push({ type: "ident", value: value.trim() });
      continue;
    }

    const three = input.slice(i, i + 3);
    if (three === "===" || three === "!==") {
      tokens.push({ type: "op", value: three.slice(0, 2) });
      i += 3;
      continue;
    }

    const two = input.slice(i, i + 2);
    if (two === "&&") {
      tokens.push({ type: "op", value: "and" });
      i += 2;
      continue;
    }
    if (two === "||") {
      tokens.push({ type: "op", value: "or" });
      i += 2;
      continue;
    }
    if (two === "==" || two === "!=" || two === ">=" || two === "<=") {
      tokens.push({ type: "op", value: two });
      i += 2;
      continue;
    }
    if (ch === ">" || ch === "<") {
      tokens.push({ type: "op", value: ch });
      i += 1;
      continue;
    }

    const isNegNum =
      ch === "-" &&
      (/[0-9]/.test(input[i + 1] ?? "") ||
        (input[i + 1] === "." && /[0-9]/.test(input[i + 2] ?? "")));
    if (isNegNum || /[0-9]/.test(ch) || (ch === "." && /[0-9]/.test(input[i + 1] ?? ""))) {
      let num = ch;
      i += 1;
      while (i < input.length && /[0-9.]/.test(input[i])) {
        num += input[i];
        i += 1;
      }
      if ((input[i] === "e" || input[i] === "E") && /[+-0-9]/.test(input[i + 1] ?? "")) {
        num += input[i];
        i += 1;
        if (input[i] === "+" || input[i] === "-") {
          num += input[i];
          i += 1;
        }
        while (i < input.length && /[0-9]/.test(input[i])) {
          num += input[i];
          i += 1;
        }
      }
      const value = Number(num);
      if (Number.isNaN(value)) {
        throw new Error(`Invalid number in rule expression: ${num}`);
      }
      tokens.push({ type: "number", value });
      continue;
    }

    if (/[a-zA-Z_]/.test(ch)) {
      let ident = ch;
      i += 1;
      while (i < input.length && /[a-zA-Z0-9_/.]/.test(input[i])) {
        ident += input[i];
        i += 1;
      }
      const lower = ident.toLowerCase();
      if (KEYWORDS.has(lower)) {
        tokens.push({ type: "op", value: lower });
      } else {
        tokens.push({ type: "ident", value: ident });
      }
      continue;
    }

    throw new Error(`Unexpected character in rule expression: ${ch}`);
  }

  tokens.push({ type: "eof" });
  return tokens;
}

class Parser {
  private pos = 0;

  constructor(private readonly tokens: Token[]) {}

  private peek(): Token {
    return this.tokens[this.pos] ?? { type: "eof" };
  }

  private consume(): Token {
    const tok = this.peek();
    this.pos += 1;
    return tok;
  }

  private matchOp(...ops: string[]): string | null {
    const tok = this.peek();
    if (tok.type === "op" && ops.includes(tok.value)) {
      this.consume();
      return tok.value;
    }
    return null;
  }

  parse(): RuleExpr {
    const expr = this.parseOr();
    if (this.peek().type !== "eof") {
      throw new Error("Unexpected tokens after rule expression");
    }
    return expr;
  }

  private parseOr(): RuleExpr {
    let left = this.parseAnd();
    while (this.matchOp("or")) {
      left = { kind: "binary", op: "or", left, right: this.parseAnd() };
    }
    return left;
  }

  private parseAnd(): RuleExpr {
    let left = this.parseNot();
    while (this.matchOp("and")) {
      left = { kind: "binary", op: "and", left, right: this.parseNot() };
    }
    return left;
  }

  private parseNot(): RuleExpr {
    if (this.matchOp("not")) {
      return { kind: "unary", op: "not", expr: this.parseNot() };
    }
    return this.parseComparison();
  }

  private parseComparison(): RuleExpr {
    const left = this.parsePrimary();
    const op = this.matchOp("==", "!=", ">=", "<=", ">", "<");
    if (op) {
      return { kind: "binary", op, left, right: this.parseComparison() };
    }
    return left;
  }

  private parsePrimary(): RuleExpr {
    const tok = this.peek();
    if (tok.type === "number") {
      this.consume();
      return { kind: "literal", value: tok.value };
    }
    if (tok.type === "string") {
      this.consume();
      return { kind: "literal", value: tok.value };
    }
    if (tok.type === "ident") {
      this.consume();
      if (this.peek().type === "lparen") {
        this.consume();
        const args: RuleExpr[] = [];
        if (this.peek().type !== "rparen") {
          args.push(this.parseOr());
          while (this.peek().type === "comma") {
            this.consume();
            args.push(this.parseOr());
          }
        }
        if (this.peek().type !== "rparen") {
          throw new Error("Expected closing parenthesis in function call");
        }
        this.consume();
        return { kind: "call", name: tok.value, args };
      }
      return { kind: "ident", name: tok.value };
    }
    if (tok.type === "lparen") {
      this.consume();
      const expr = this.parseOr();
      if (this.peek().type !== "rparen") {
        throw new Error("Expected closing parenthesis");
      }
      this.consume();
      return expr;
    }
    throw new Error("Unexpected token in rule expression");
  }
}

export function parseRuleExpression(source: string): RuleExpr {
  return new Parser(tokenize(source.trim())).parse();
}

export function tryParseRuleExpression(source: string | undefined): RuleExpr | null {
  const trimmed = source?.trim();
  if (!trimmed) return null;
  try {
    return parseRuleExpression(trimmed);
  } catch {
    return null;
  }
}

const COMPARISON_OPS = new Set(["==", "!=", ">=", "<=", ">", "<"]);
const FLIP_OP: Record<string, string> = { "<": ">", ">": "<", "<=": ">=", ">=": "<=" };
const OPPOSITE_ORDER_OP: Record<string, string> = { "<": ">=", ">=": "<", ">": "<=", "<=": ">" };

export type SingleComparison = {
  property: string;
  op: string;
  value: string | number | boolean;
  valueKind: "literal" | "ident";
};

export function extractSingleComparison(expr: RuleExpr): SingleComparison | null {
  if (expr.kind !== "binary" || !COMPARISON_OPS.has(expr.op)) return null;
  if (expr.left.kind === "ident") {
    if (expr.right.kind === "literal") {
      return {
        property: expr.left.name,
        op: expr.op,
        value: expr.right.value,
        valueKind: "literal",
      };
    }
    if (expr.right.kind === "ident") {
      return { property: expr.left.name, op: expr.op, value: expr.right.name, valueKind: "ident" };
    }
  }
  if (expr.right.kind === "ident" && expr.left.kind === "literal") {
    return {
      property: expr.right.name,
      op: FLIP_OP[expr.op] ?? expr.op,
      value: expr.left.value,
      valueKind: "literal",
    };
  }
  return null;
}

export function extractSingleNumericBound(
  source: string
): { property: string; op: string; value: number } | null {
  const ast = tryParseRuleExpression(source);
  if (!ast) return null;
  const cmp = extractSingleComparison(ast);
  if (!cmp || typeof cmp.value !== "number" || !Number.isFinite(cmp.value)) return null;
  return { property: cmp.property, op: cmp.op, value: cmp.value };
}

export type RangeBounds = {
  property: string;
  min: number;
  max: number;
  kind: "exceedance" | "inRange";
};

export function extractRangeBoundsFromAst(ast: RuleExpr): RangeBounds | null {
  if (ast.kind !== "binary") return null;
  const left = extractSingleComparison(ast.left);
  const right = extractSingleComparison(ast.right);
  if (
    !left ||
    !right ||
    left.property !== right.property ||
    typeof left.value !== "number" ||
    typeof right.value !== "number" ||
    !Number.isFinite(left.value) ||
    !Number.isFinite(right.value) ||
    !(left.value < right.value)
  ) {
    return null;
  }
  if (ast.op === "or" && left.op === "<" && right.op === ">") {
    return { property: left.property, min: left.value, max: right.value, kind: "exceedance" };
  }
  if (ast.op === "and" && left.op === ">=" && right.op === "<=") {
    return { property: left.property, min: left.value, max: right.value, kind: "inRange" };
  }
  return null;
}

export function extractRangeBounds(source: string): RangeBounds | null {
  const ast = tryParseRuleExpression(source);
  return ast ? extractRangeBoundsFromAst(ast) : null;
}

function isComplementOperand(cmp: SingleComparison): boolean {
  return (
    typeof cmp.value === "number" ||
    (cmp.valueKind === "ident" && (cmp.value === "true" || cmp.value === "false"))
  );
}

/** True when `a` and `b` fire on exact opposite conditions (one-sided threshold, range, or equality). */
export function areComplementRuleExpressions(
  a: string | undefined,
  b: string | undefined
): boolean {
  const astA = tryParseRuleExpression(a);
  const astB = tryParseRuleExpression(b);
  if (!astA || !astB) return false;

  const rangeA = extractRangeBoundsFromAst(astA);
  const rangeB = extractRangeBoundsFromAst(astB);
  if (rangeA && rangeB) {
    return (
      rangeA.kind !== rangeB.kind &&
      rangeA.property === rangeB.property &&
      rangeA.min === rangeB.min &&
      rangeA.max === rangeB.max
    );
  }

  const cmpA = extractSingleComparison(astA);
  const cmpB = extractSingleComparison(astB);
  if (!cmpA || !cmpB || cmpA.property !== cmpB.property) return false;

  if (
    typeof cmpA.value === "number" &&
    typeof cmpB.value === "number" &&
    cmpA.value === cmpB.value &&
    OPPOSITE_ORDER_OP[cmpA.op] === cmpB.op
  ) {
    return true;
  }

  if (isComplementOperand(cmpA) && isComplementOperand(cmpB)) {
    if (
      cmpA.op === "==" &&
      cmpB.op === "==" &&
      ((cmpA.value === "true" && cmpB.value === "false") ||
        (cmpA.value === "false" && cmpB.value === "true"))
    ) {
      return true;
    }
    if (
      cmpA.value === cmpB.value &&
      ((cmpA.op === "==" && cmpB.op === "!=") || (cmpA.op === "!=" && cmpB.op === "=="))
    ) {
      return true;
    }
  }

  return false;
}
