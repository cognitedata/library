import { TEST_WORK_ORDER_VIEW } from "@/test-utils/genericDmFixtures";
import { describe, expect, it } from "vitest";
import {
  detectTargetHint,
  extractAiApplyMeta,
  extractAiRelationFields,
  scopeDraftFromAiMeta,
} from "./ruleGroupAiUtils";

describe("ruleGroupAiUtils", () => {
  it("extractAiRelationFields hoists nested or top-level relation fields", () => {
    expect(
      extractAiRelationFields({
        expression: "workOrders_any == true",
        propertyBinding: {
          property: "workOrders",
          relationView: TEST_WORK_ORDER_VIEW,
          relationLinkProperty: "asset",
        },
      })
    ).toMatchObject({ relationView: TEST_WORK_ORDER_VIEW, relationLinkProperty: "asset" });
  });

  it("detectTargetHint distinguishes asset, timeseries, and both", () => {
    expect(detectTargetHint("Color timeseries when latest value > 50")).toBe("timeseries");
    expect(detectTargetHint("Color all asset shapes when name equals test")).toBe("asset");
    expect(detectTargetHint("asset and timeseries threshold rules")).toBe("both");
  });

  it("extractAiApplyMeta and scopeDraftFromAiMeta normalize AI target metadata", () => {
    expect(
      extractAiApplyMeta({ bundleName: "  Safety  ", assignTarget: "all_asset_shapes" })
    ).toEqual({
      bundleName: "Safety",
      assignTarget: "all_asset_shapes",
    });
    expect(extractAiApplyMeta({ bundleName: "   ", assignTarget: "invalid" })).toEqual({});
    expect(
      scopeDraftFromAiMeta(
        { mode: "specific", resources: [{ externalId: "x" }], unlinkedShapeKeys: [] },
        { assignTarget: "all" }
      ).mode
    ).toBe("all");
  });
});
