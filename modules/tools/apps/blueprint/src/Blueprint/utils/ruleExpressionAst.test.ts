import { parseRuleExpression } from "./ruleExpressionAst";

describe("ruleExpressionAst", () => {
  it("parses literals, identifiers, and comparisons", () => {
    const ast = parseRuleExpression('riskScore > 10 and status == "open"');
    expect(ast).toEqual({
      kind: "binary",
      op: "and",
      left: {
        kind: "binary",
        op: ">",
        left: { kind: "ident", name: "riskScore" },
        right: { kind: "literal", value: 10 },
      },
      right: {
        kind: "binary",
        op: "==",
        left: { kind: "ident", name: "status" },
        right: { kind: "literal", value: "open" },
      },
    });
  });

  it("parses unary not and function calls", () => {
    const ast = parseRuleExpression("not isempty(tag)");
    expect(ast).toEqual({
      kind: "unary",
      op: "not",
      expr: {
        kind: "call",
        name: "isempty",
        args: [{ kind: "ident", name: "tag" }],
      },
    });
  });

  it("throws on unterminated string", () => {
    expect(() => parseRuleExpression('"broken')).toThrow("Unterminated string");
  });
});
