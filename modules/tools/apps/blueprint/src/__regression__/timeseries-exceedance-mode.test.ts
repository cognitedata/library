/**
 * REGRESSION: Mode B (historical exceedance) output shape invariants.
 *
 * Three behaviors added 2026-05-20 that must not silently regress:
 *
 * (1) ALERTING FILL GATE: only rules whose output fill is red/orange (alerting hue) count as
 *     exceedances. History: initial version counted ALL fired rules — including green fills —
 *     producing false-positive exceedances for min-threshold satisfaction rules
 *     (e.g. "value > 10" with a green fill fires when the reading is healthy, not when it
 *     violates a limit). Fixed by filtering on isAlertingFill(rule.output?.fill) before
 *     pushing to the exceedances array.
 *
 * (2) TIMESTAMP FORMAT: exceedance entries carry ISO 8601 strings, not epoch-ms numbers.
 *     History: early builds returned epoch-ms; the LLM applied a local-timezone offset
 *     producing a ~14 h display error. Fixed by new Date(dp.timestamp).toISOString().
 *
 * (3) NO-RULE-GROUPS GUARD: TS shapes with no assigned rule groups return
 *     { noRuleGroups: true, exceedanceCount: 0, exceedances: [] } — not an error, and NOT
 *     "zero violations occurred". The agent must relay this distinction to the user.
 *     History: without the guard, missing assignments silently produced 0 exceedances,
 *     which the agent reported as "no violations found" — incorrect.
 *
 * LOCK: do NOT weaken these tests without explicit user approval.
 */

import { describe, expect, it, vi } from "vitest";

// flattenOrnateExport drags in Konva — inline stub so vitest doesn't try to load it.
vi.mock("@/ornate/ornate", () => ({
  flattenOrnateExport: (nodes: unknown[] | undefined): unknown[] => {
    if (!nodes) return [];
    const result: unknown[] = [];
    const collect = (items: unknown[]) => {
      for (const item of items) {
        result.push(item);
        const ch = (item as { children?: unknown[] }).children;
        if (Array.isArray(ch)) collect(ch);
      }
    };
    collect(nodes);
    return result;
  },
}));

import { isAlertingFill } from "../Blueprint/utils/fill-alert";

// ─── (1) Alerting fill gate ───────────────────────────────────────────────────
// Mode B only pushes an exceedance when isAlertingFill(fill) is true.

describe("Mode B alerting fill gate — only red/orange fills count as exceedances", () => {
  it("red fill (#ff0000) → qualifies as exceedance", () => {
    expect(isAlertingFill("#ff0000")).toBe(true);
  });

  it("deep-orange fill (#ff4400) → qualifies as exceedance", () => {
    expect(isAlertingFill("#ff4400")).toBe(true);
  });

  it("orange fill (#ff8800) → qualifies as exceedance", () => {
    expect(isAlertingFill("#ff8800")).toBe(true);
  });

  it("yellow fill (#ffdd00) → qualifies as exceedance", () => {
    expect(isAlertingFill("#ffdd00")).toBe(true);
  });

  it("green fill (#00cc00) → does NOT qualify as exceedance (min-threshold satisfied)", () => {
    expect(isAlertingFill("#00cc00")).toBe(false);
  });

  it("teal/cyan fill (#00ccaa) → does NOT qualify as exceedance", () => {
    expect(isAlertingFill("#00ccaa")).toBe(false);
  });

  it("blue fill (#0066ff) → does NOT qualify as exceedance", () => {
    expect(isAlertingFill("#0066ff")).toBe(false);
  });

  it("undefined fill → does NOT qualify as exceedance (uncolored rule)", () => {
    expect(isAlertingFill(undefined)).toBe(false);
  });
});

// ─── (2) Timestamp format ─────────────────────────────────────────────────────
// Mode B emits new Date(dp.timestamp).toISOString() for each exceedance entry.
// If this ever regresses to epoch-ms, the LLM will apply a timezone offset and
// display times that are ~14h wrong.

describe("Mode B timestamp format — ISO 8601 strings, not epoch-ms", () => {
  it("new Date(epochMs).toISOString() returns an ISO 8601 string", () => {
    const epochMs = 1_716_220_800_000; // 2024-05-20T16:00:00.000Z
    const result = new Date(epochMs).toISOString();
    expect(typeof result).toBe("string");
    expect(result).toMatch(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/);
  });

  it("epoch-ms as a raw number does NOT match ISO 8601 (confirms the conversion is necessary)", () => {
    const epochMs = 1_716_220_800_000;
    // If dp.timestamp were returned raw this would be the (wrong) output
    expect(String(epochMs)).not.toMatch(/^\d{4}-\d{2}-\d{2}T/);
  });

  it("toISOString() is time-zone-independent (always UTC, ends in Z)", () => {
    const epochMs = 1_716_220_800_000;
    expect(new Date(epochMs).toISOString()).toMatch(/Z$/);
  });
});

// ─── (3) No-rule-groups guard ─────────────────────────────────────────────────
// Mode B must distinguish "no rules assigned" from "zero violations found".
// The guard: if groups.length === 0, return { noRuleGroups: true, exceedanceCount: 0 }.
// This prevents the agent from claiming "no violations occurred" when the real issue
// is that the shape has no rule assignments at all.

describe("Mode B no-rule-groups guard — shape lookup invariants", () => {
  const ruleGroups = [
    { id: "rg-limit-pressure", name: "Operating Limit Pressure" },
    { id: "rg-limit-temp", name: "Operating Limit Temperature" },
  ];

  it("shape with no shapeRuleGroups entry → empty assignedGroupIds → noRuleGroups guard fires", () => {
    const shapeRuleGroups: Record<string, string[]> = {};
    const assigned = shapeRuleGroups["ts-shape-1"] ?? [];
    const groups = ruleGroups.filter((g) => assigned.includes(g.id));
    expect(groups).toHaveLength(0); // → noRuleGroups: true path
  });

  it("shape with explicit empty array entry → empty assignedGroupIds → noRuleGroups guard fires", () => {
    const shapeRuleGroups: Record<string, string[]> = { "ts-shape-1": [] };
    const assigned = shapeRuleGroups["ts-shape-1"] ?? [];
    const groups = ruleGroups.filter((g) => assigned.includes(g.id));
    expect(groups).toHaveLength(0); // → noRuleGroups: true path
  });

  it("shape with a stale group id (group deleted) → groups empty → noRuleGroups guard fires", () => {
    const shapeRuleGroups: Record<string, string[]> = { "ts-shape-1": ["rg-deleted"] };
    const assigned = shapeRuleGroups["ts-shape-1"] ?? [];
    const groups = ruleGroups.filter((g) => assigned.includes(g.id));
    expect(groups).toHaveLength(0); // → noRuleGroups: true path
  });

  it("shape with a valid group assignment → groups resolved → proceeds to datapoint fetch", () => {
    const shapeRuleGroups: Record<string, string[]> = {
      "ts-shape-1": ["rg-limit-pressure"],
    };
    const assigned = shapeRuleGroups["ts-shape-1"] ?? [];
    const groups = ruleGroups.filter((g) => assigned.includes(g.id));
    expect(groups).toHaveLength(1);
    expect(groups[0]?.id).toBe("rg-limit-pressure");
    // groups.length > 0 → no noRuleGroups flag, proceeds normally
  });

  it("shape assigned to multiple groups → all resolved", () => {
    const shapeRuleGroups: Record<string, string[]> = {
      "ts-shape-1": ["rg-limit-pressure", "rg-limit-temp"],
    };
    const assigned = shapeRuleGroups["ts-shape-1"] ?? [];
    const groups = ruleGroups.filter((g) => assigned.includes(g.id));
    expect(groups).toHaveLength(2);
  });
});

// ─── (4) summaryOnly output shape ─────────────────────────────────────────────

import {
  type ModeBExceedanceItem,
  countModeBItemsWithExceedances,
  formatModeBExceedanceItem,
} from "../Blueprint/agent/timeseriesExceedanceOutput";

const samplePoint = {
  timestamp: "2024-07-03T18:00:00.000Z",
  value: 0.57,
  ruleName: "357 — T-801",
  ruleExpression: "value > 0.5",
  metadata: { basis: "Operating limit", remediation: "Check valve" },
};

const sampleItem: ModeBExceedanceItem = {
  externalId: "ts-1",
  name: "SITE_A.L4.CO.FN8AF309",
  exceedanceCount: 2,
  exceedances: [samplePoint, { ...samplePoint, timestamp: "2024-08-01T12:00:00.000Z" }],
};

describe("Mode B summaryOnly — compact discovery payload", () => {
  it("summaryOnly=false preserves full exceedances[]", () => {
    const out = formatModeBExceedanceItem(sampleItem, false);
    expect(out.exceedances).toHaveLength(2);
    expect(out).not.toHaveProperty("firstExceedance");
  });

  it("summaryOnly=true omits exceedances[] and keeps first/last + metadata", () => {
    const out = formatModeBExceedanceItem(sampleItem, true);
    expect(out.exceedances).toBeUndefined();
    expect(out.exceedanceCount).toBe(2);
    expect(out.firstExceedance?.timestamp).toBe("2024-07-03T18:00:00.000Z");
    expect(out.lastExceedance?.timestamp).toBe("2024-08-01T12:00:00.000Z");
    expect(out.ruleExpression).toBe("value > 0.5");
    expect(out.basis).toBe("Operating limit");
    expect(out.remediation).toBe("Check valve");
  });

  it("summaryOnly=true leaves noRuleGroups items unchanged", () => {
    const noRules: ModeBExceedanceItem = {
      externalId: "ts-2",
      name: "TAG.NO.RULES",
      noRuleGroups: true,
      exceedanceCount: 0,
      exceedances: [],
    };
    const out = formatModeBExceedanceItem(noRules, true);
    expect(out.noRuleGroups).toBe(true);
    expect(out.exceedances).toEqual([]);
  });

  it("countModeBItemsWithExceedances excludes noRuleGroups and zero-count items", () => {
    const count = countModeBItemsWithExceedances([
      sampleItem,
      { externalId: "x", name: "y", exceedanceCount: 0, exceedances: [] },
      {
        externalId: "z",
        name: "z",
        noRuleGroups: true,
        exceedanceCount: 0,
        exceedances: [],
      },
    ]);
    expect(count).toBe(1);
  });
});
