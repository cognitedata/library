import type { Rule, RuleOutput } from "@/Blueprint/typings";
import { TEST_RELATION_SPACE, TEST_WORK_ORDER_VIEW } from "@/test-utils/genericDmFixtures";
import { describe, expect, it } from "vitest";
import {
  isRelationRuleGroup,
  parseRelationRuleExpressions,
  ruleHasRelationBinding,
} from "./relation-rule-parse";

const config = {
  Asset: { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
} as const;

describe("relation-rule-parse", () => {
  it("parses COUNT relation rule expressions back into form fields", () => {
    const rule: Rule<RuleOutput> = {
      id: "r1",
      type: "single",
      expression: "activities_count > 2",
      output: { fill: "#ff0000" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteAsset",
          version: "v1",
          property: "activities",
          extractor: "NAME",
          relationType: "reverse_direct",
          relationView: { space: "maint", externalId: "WorkOrder", version: "v1" },
          relationLinkProperty: "asset",
        },
      ],
    };

    const parsed = parseRelationRuleExpressions(rule, config as never);
    expect(parsed?.conditions[0]).toMatchObject({
      property: "activities",
      aggregationFn: "COUNT",
      thresholdOperator: "greater than",
      thresholdValue: "2",
      relationLinkProperty: "asset",
    });
    expect(ruleHasRelationBinding(rule)).toBe(true);
    expect(isRelationRuleGroup({ id: "g1", name: "G", rules: [rule] })).toBe(true);
  });

  it("resolves Asset data source when relationView is on propertyBinding.view and infers aggregation fn", () => {
    const rule: Rule<RuleOutput> = {
      id: "r1",
      type: "single",
      expression: "workOrders_count > 0",
      output: { fill: "#ef4444" },
      propertyBinding: [
        {
          space: TEST_RELATION_SPACE,
          view: "WorkOrder",
          version: "v1",
          property: "workOrders",
          extractor: "METADATA",
          relationView: TEST_WORK_ORDER_VIEW,
          relationLinkProperty: "asset",
        },
      ],
    };
    const parsed = parseRelationRuleExpressions(rule, {
      Asset: { space: "sp_enterprise_read_only", externalId: "EnterpriseAsset", version: "v1" },
    } as never);
    expect(parsed?.conditions[0]?.dataSourceKey).toBe("Asset");
    expect(parsed?.conditions[0]?.aggregationFn).toBe("COUNT");
  });
});
