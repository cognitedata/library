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

    const two = input.slice(i, i + 2);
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

    if (/[0-9]/.test(ch) || (ch === "." && /[0-9]/.test(input[i + 1] ?? ""))) {
      let num = ch;
      i += 1;
      while (i < input.length && /[0-9.]/.test(input[i])) {
        num += input[i];
        i += 1;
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
      while (i < input.length && /[a-zA-Z0-9_/]/.test(input[i])) {
        ident += input[i];
        i += 1;
      }
      if (KEYWORDS.has(ident)) {
        tokens.push({ type: "op", value: ident });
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
