import { describe, expect, it } from "vitest";
import {
  AGENT_QUERY_DEFAULT_LIMIT,
  AGENT_QUERY_MAX_LIMIT,
  CANVAS_ASSET_IN_BATCH,
  chunkArray,
  encodeTabularRows,
  formatAgentMeta,
  formatAgentQueryResult,
  parseAgentQueryLimit,
  simplifyViewPropertyType,
} from "./agentCompactFormat";

describe("agentCompactFormat", () => {
  it("encodeTabularRows formats empty and non-empty rows", () => {
    expect(encodeTabularRows([], ["a", "b"])).toBe("[0,]{a,b}:");
    const table = encodeTabularRows(
      [
        { a: "x", b: 1 },
        { a: "y,comma", b: 2 },
      ],
      ["a", "b"]
    );
    expect(table).toContain("[2,]{a,b}:");
    expect(table).toContain('"y,comma"');
  });

  it("formatAgentMeta joins key=value pairs", () => {
    expect(formatAgentMeta({ totalCount: 5, truncated: false })).toBe(
      "totalCount=5 truncated=false"
    );
  });

  it("formatAgentQueryResult wraps meta and table in toon fence", () => {
    const out = formatAgentQueryResult({ totalCount: 1 }, [{ name: "Pump" }], ["name"]);
    expect(out).toContain("totalCount=1");
    expect(out).toContain("```toon");
    expect(out).toContain("[1,]{name}:");
  });

  it("simplifyViewPropertyType handles string and nested types", () => {
    expect(simplifyViewPropertyType({ type: "string" })).toBe("string");
    expect(simplifyViewPropertyType({ type: { type: "number" } })).toBe("number");
    expect(simplifyViewPropertyType(null)).toBe("unknown");
  });

  it("parseAgentQueryLimit clamps to defaults and max", () => {
    expect(parseAgentQueryLimit(undefined)).toBe(AGENT_QUERY_DEFAULT_LIMIT);
    expect(parseAgentQueryLimit(999)).toBe(AGENT_QUERY_MAX_LIMIT);
    expect(parseAgentQueryLimit(3)).toBe(3);
    expect(parseAgentQueryLimit(-1)).toBe(AGENT_QUERY_DEFAULT_LIMIT);
  });

  it("chunkArray splits and handles edge cases", () => {
    expect(chunkArray([1, 2, 3, 4], 2)).toEqual([
      [1, 2],
      [3, 4],
    ]);
    expect(chunkArray([], 10)).toEqual([]);
    expect(chunkArray([1], 0)).toEqual([[1]]);
    expect(CANVAS_ASSET_IN_BATCH).toBeGreaterThan(0);
  });
});
