import type { Rule, RuleOutput } from "@/Blueprint/typings";
import { parseRelationRuleExpression } from "@/Blueprint/utils/relation-rule-parse";
import { TEST_RELATION_SPACE, TEST_WORK_ORDER_VIEW } from "@/__test-utils__/genericDmFixtures";
import { describe, expect, it } from "vitest";

import {
  aiDraftsToRules,
  detectTargetHint,
  extractAiApplyMeta,
  extractAiRelationFields,
  pendingActionToDrafts,
  scopeDraftFromAiMeta,
} from "./ruleGroupAiUtils";

const enterpriseConfig = {
  Asset: { space: "sp_enterprise_read_only", externalId: "EnterpriseAsset", version: "v1" },
} as const;

describe("extractAiRelationFields", () => {
  it("hoists relation fields nested inside propertyBinding", () => {
    const fields = extractAiRelationFields({
      expression: "workOrders_any == true",
      propertyBinding: {
        property: "workOrders",
        relationView: TEST_WORK_ORDER_VIEW,
        relationLinkProperty: "asset",
      },
    });
    expect(fields.relationView).toEqual(TEST_WORK_ORDER_VIEW);
    expect(fields.relationLinkProperty).toBe("asset");
  });

  it("reads relation fields from rule top-level", () => {
    const fields = extractAiRelationFields({
      relationView: TEST_WORK_ORDER_VIEW,
      relationLinkProperty: " asset ",
      relationFilterCondition: "status == 'COMP'",
    });
    expect(fields.relationLinkProperty).toBe("asset");
    expect(fields.relationFilterCondition).toBe("status == 'COMP'");
  });
});

describe("detectTargetHint", () => {
  it("detects timeseries-only prompts", () => {
    expect(detectTargetHint("Color timeseries when latest value > 50")).toBe("timeseries");
  });

  it("detects asset-only prompts", () => {
    expect(detectTargetHint("Color all asset shapes when name equals test")).toBe("asset");
  });

  it("returns both when asset and timeseries cues appear", () => {
    expect(detectTargetHint("asset and timeseries threshold rules")).toBe("both");
  });
});

describe("CREATE_RULE_AI_TASK_PREFIX", () => {
  it("documents latest_value for timeseries threshold rules", async () => {
    const { CREATE_RULE_AI_TASK_PREFIX } = await import("./ruleGroupAiUtils");
    expect(CREATE_RULE_AI_TASK_PREFIX).toContain("latest_value");
    expect(CREATE_RULE_AI_TASK_PREFIX).toContain("CURRENT_VALUE");
  });
});

describe("extractAiApplyMeta", () => {
  it("parses bundle name and assign target", () => {
    expect(
      extractAiApplyMeta({
        bundleName: "  Safety bundle  ",
        assignTarget: "all_asset_shapes",
      })
    ).toEqual({
      bundleName: "Safety bundle",
      assignTarget: "all_asset_shapes",
    });
    expect(extractAiApplyMeta({ assignTarget: "all" })).toEqual({ assignTarget: "all" });
  });

  it("omits empty bundle names and invalid assign targets", () => {
    expect(extractAiApplyMeta({ bundleName: "   " })).toEqual({});
    expect(extractAiApplyMeta({ assignTarget: "invalid" })).toEqual({});
  });
});

describe("scopeDraftFromAiMeta", () => {
  const specific = {
    mode: "specific" as const,
    resources: [{ externalId: "picked" }],
    unlinkedShapeKeys: [],
  };

  it("turns every all… target into All, whatever was chosen before", () => {
    for (const assignTarget of ["all", "all_asset_shapes", "all_timeseries_shapes"] as const) {
      expect(scopeDraftFromAiMeta(specific, { assignTarget }).mode).toBe("all");
    }
  });

  it("turns a specific target into those resources, named from the canvas", () => {
    const draft = scopeDraftFromAiMeta(
      { mode: "all", resources: [], unlinkedShapeKeys: [] },
      { assignTarget: "specific", assignResources: ["ts-1", "ts-2"] },
      [{ key: "chip-1", link: { kind: "timeseries", externalId: "ts-1" }, name: "Temp" }]
    );
    expect(draft).toEqual({
      mode: "specific",
      resources: [{ externalId: "ts-1", kind: "timeseries", name: "Temp" }, { externalId: "ts-2" }],
      unlinkedShapeKeys: [],
    });
  });

  it("keeps the current choice without a target, or for specific without resources", () => {
    expect(scopeDraftFromAiMeta(specific, undefined)).toBe(specific);
    expect(scopeDraftFromAiMeta(specific, { assignTarget: "specific" })).toBe(specific);
  });
});

describe("extractAiApplyMeta specific target", () => {
  it("reads the resources of a specific target", () => {
    expect(
      extractAiApplyMeta({
        assignTarget: "specific",
        assignResourceExternalIds: [" a ", "b", "a", ""],
      })
    ).toEqual({ assignTarget: "specific", assignResources: ["a", "b"] });
  });
});

describe("pendingActionToDrafts", () => {
  it("returns empty array when rules missing", () => {
    expect(pendingActionToDrafts(null)).toEqual([]);
    expect(pendingActionToDrafts({})).toEqual([]);
  });
});

describe("aiDraftsToRules relation round-trip for edit form", () => {
  it("merges relationType when relation fields are only on propertyBinding", () => {
    const drafts = pendingActionToDrafts({
      rules: [
        {
          expression: "workOrders_any == true",
          fill: "#ef4444",
          propertyBinding: {
            property: "workOrders",
            space: TEST_RELATION_SPACE,
            view: "WorkOrder",
            version: "v1",
            extractor: "METADATA",
            relationView: TEST_WORK_ORDER_VIEW,
            relationLinkProperty: "asset",
          },
        },
      ],
    });
    const [rule] = aiDraftsToRules(drafts);
    expect(rule.propertyBinding?.[0]?.relationType).toBe("reverse_direct");
    expect(rule.propertyBinding?.[0]?.property).toBe("workOrders");

    const parsed = parseRelationRuleExpression(rule as Rule<RuleOutput>, enterpriseConfig as never);
    expect(parsed?.property).toBe("workOrders");
    expect(parsed?.dataSourceKey).toBe("Asset");
    expect(parsed?.aggregationFn).toBe("ANY");
    expect(parsed?.isRelationMode).toBe(true);
  });
});
