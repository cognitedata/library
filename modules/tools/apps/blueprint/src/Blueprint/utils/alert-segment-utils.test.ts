import type { RuleGroup, RuleOutput } from "@/Blueprint/typings";
import { describe, expect, it } from "vitest";
import {
  effectiveFillForAlertSegment,
  findMatchingRuleForAlertSegment,
} from "./alert-segment-utils";
import { alertFillTier } from "./fill-alert";

describe("alert-segment-utils", () => {
  const relationGroup = {
    id: "g-rel",
    name: "Work Orders",
    rules: [
      {
        id: "r1",
        name: "Has WO",
        expression: "workOrders_count > 0",
        output: { fill: "#ff0000" },
        propertyBinding: [
          {
            space: "cdf_cdm",
            view: "RELATION",
            version: "v1",
            property: "workOrders",
            relationType: "reverse_direct",
            relationView: { space: "cdf_cdm", externalId: "WorkOrder", version: "v1" },
            relationLinkProperty: "asset",
          },
        ],
      },
    ],
  } as unknown as RuleGroup;

  it("resolves fill from rule definition when relation segment has no fill", () => {
    const segment: RuleOutput = {
      id: "g-rel",
      expression: "workOrders_count > 0",
      relationCount: 3,
    };
    const rule = findMatchingRuleForAlertSegment(segment, relationGroup);
    const fill = effectiveFillForAlertSegment(segment, relationGroup, rule);
    expect(alertFillTier(fill)).toBe("red");
  });

  it("matches rule by expression when available", () => {
    const segment: RuleOutput = { id: "g-rel", expression: "workOrders_count > 0" };
    const rule = findMatchingRuleForAlertSegment(segment, relationGroup);
    expect(rule?.expression).toBe("workOrders_count > 0");
  });

  it("returns segment fill directly when present", () => {
    const segment: RuleOutput = { id: "g-rel", fill: "#00ff00" };
    expect(effectiveFillForAlertSegment(segment, relationGroup, undefined)).toBe("#00ff00");
  });

  it("returns undefined for scalar groups without segment fill", () => {
    const scalarGroup = {
      id: "g-scalar",
      rules: [{ id: "r1", expression: "x > 1", output: { fill: "#f00" } }],
    } as unknown as RuleGroup;
    expect(
      effectiveFillForAlertSegment({ id: "g-scalar" }, scalarGroup, undefined)
    ).toBeUndefined();
  });

  it("findMatchingRuleForAlertSegment falls back to first relation rule", () => {
    const segment: RuleOutput = { id: "g-rel" };
    const rule = findMatchingRuleForAlertSegment(segment, relationGroup);
    expect(rule?.expression).toBe("workOrders_count > 0");
  });

  it("effectiveFillForAlertSegment uses group rule output when rule arg missing", () => {
    const segment: RuleOutput = { id: "g-rel", expression: "workOrders_count > 0" };
    expect(effectiveFillForAlertSegment(segment, relationGroup, undefined)).toBe("#ff0000");
  });
});
