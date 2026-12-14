import { pendingRuleGraphSnapshotRef } from "@/Blueprint/state";
import type { BlueprintDefinition, PropertyBinding, RuleGroup } from "@/Blueprint/typings";
import { TEST_RELATION_SPACE, TEST_WORK_ORDER_VIEW } from "@/__test-utils__/genericDmFixtures";
import { createMockCogniteClient } from "@/test-utils";
import { makeBlueprintDefinition, makeRule, makeRuleGroup } from "@/test-utils/factories";
import type { Datapoints } from "@cognite/sdk";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { evaluateRuleExpression } from "@/Blueprint/utils/compileRuleExpression";
import {
  expandShapeKeyAliases,
  lookupPropertyBindingsForShape,
} from "@/Blueprint/utils/rule-shape-keys";
import { buildRuleTargeting, ruleGroupsForShape } from "@/Blueprint/utils/rule-targeting";
import { isBindingForResource } from "@/utils/cdf/data-sources/catalog";
import { chooseInstanceSpace } from "@/utils/cdf/data-sources/instance-space";
import { bindingValueKey } from "@/utils/cdf/data-sources/resolve-binding";
import { legacyKindFromViewName } from "@/utils/cdf/data-sources/view-kind";

import {
  type AttributeData,
  EAGER_RELATION_PREFETCH_MAX_UNIQUE_ASSETS,
  RULE_EVAL_STAGE_HYDRATED_EVENT,
  RULE_TOGGLE_CANVAS_VISIBLE_EVENT,
  TOGGLE_FETCH_SUPPRESS_MS,
  applyLinkOverrides,
  bindingsReferencedInRuleExpression,
  buildCandidateAssetViewReferences,
  buildParsedAttributesForRule,
  buildRuleBindingsKey,
  buildRuleEvaluationQueryKey,
  collectEnabledAssetScalarBindingPropertyKeys,
  computeAttributeDataContentSig,
  computeRuleEnabledSig,
  countUniqueLinkedAssetRefs,
  endUndoRulesPaintSpan,
  executeRelationPrefetch,
  getAdditiveOnlyBindingGroupIds,
  hasNewPropertyBindingShapeKeys,
  hasNewRuleGroupsInSig,
  hasReverseRelationRules,
  isDatapointExtractor,
  isVirtualLatestValueProperty,
  linkOverrideFromAttrs,
  linkedAssetInstanceSpace,
  linkedResourcesSignature,
  linkedShapeKeysFromBlueprint,
  mergeDatapointsSeries,
  mergeResourcesByExternalId,
  normalizeAttributeValue,
  parsePropertyBindings,
  requiredAssetBindingProperties,
  resolveBlueprintRefForEval,
  resolveEvalRuleGroupIdsForShape,
  retainRemovedShapeBindings,
  ruleEvalDmConfigKey,
  ruleEvalFetchCacheHit,
  ruleEvalSourceSignature,
  ruleFieldValuesByProperty,
  seedBindingsFromSameResource,
  shapeKeysAssignedToGroups,
  shouldSuppressFetchChangedAfterCachedPass,
  startUndoRulesPaintSpan,
  unresolvedHydratedShapeKeys,
  withLinkSeedBindings,
  withLinkSeedRuleGroups,
  withUnevaluatedResultsCleared,
} from "./useRuleGroupEvaluation.lib";

const fetchRelationReverseBatchCached = vi.hoisted(() => vi.fn());
const hydrateRelationRefsFromQueryCache = vi.hoisted(() => vi.fn(() => false));

// Query cache utility is statically imported; stubbed to control cached query hydration in tests.
vi.mock("@/Blueprint/utils/relation-query-cache", () => ({
  fetchRelationReverseBatchCached,
  hydrateRelationRefsFromQueryCache,
}));

function makeBlueprint(overrides: Partial<BlueprintDefinition> = {}): BlueprintDefinition {
  return {
    externalId: "bp-1",
    name: "Test",
    createdBy: { email: "test@example.com", role: "editor" },
    lastOpened: 0,
    nonPDFFiles: [],
    ornateShapes: [],
    timeSeriesTags: [],
    ruleBundles: [],
    ruleGroups: [],
    ...overrides,
  };
}

describe("ruleFieldValuesByProperty", () => {
  it("names each evaluated value by its property, first view with a value wins", () => {
    expect(
      ruleFieldValuesByProperty({
        "sp:Inspection/v1#corrosionRate": 5,
        "sp:Other/v1#corrosionRate": 7,
        "sp:Inspection/v1#basis": null,
        "sp:Inspection/v1#note": "",
        "sp:Other/v1#basis": "API 570",
        plainName: 3,
      } as unknown as Parameters<typeof ruleFieldValuesByProperty>[0])
    ).toEqual({ corrosionRate: 5, basis: "API 570" });
    expect(ruleFieldValuesByProperty(undefined)).toEqual({});
  });
});

describe("exported eval constants", () => {
  it("exposes toggle suppression window and canvas-visible event name", () => {
    expect(TOGGLE_FETCH_SUPPRESS_MS).toBe(10_000);
    expect(RULE_TOGGLE_CANVAS_VISIBLE_EVENT).toBe("rule-toggle-canvas-visible");
  });
});

describe("shouldSuppressFetchChangedAfterCachedPass", () => {
  it("does not suppress when no cached pass timestamp was recorded", () => {
    // Without the > 0 guard this would be true at early page load (now - 0 < 10_000).
    expect(shouldSuppressFetchChangedAfterCachedPass(0, 250)).toBe(false);
  });

  it("would falsely suppress at startup without the > 0 guard", () => {
    const naiveSuppress = (lastAt: number, now: number) => now - lastAt < TOGGLE_FETCH_SUPPRESS_MS;
    expect(naiveSuppress(0, 250)).toBe(true);
    expect(shouldSuppressFetchChangedAfterCachedPass(0, 250)).toBe(false);
  });

  it("suppresses shortly after a cached rule-state pass", () => {
    expect(shouldSuppressFetchChangedAfterCachedPass(1_000, 1_200)).toBe(true);
  });

  it("does not suppress after the suppression window elapses", () => {
    expect(shouldSuppressFetchChangedAfterCachedPass(1_000, 12_000)).toBe(false);
  });
});

describe("buildRuleBindingsKey", () => {
  it("sorts binding entries and includes relation metadata", () => {
    const reverseBinding: PropertyBinding = {
      space: "sp",
      version: "v1",
      property: "count",
      view: "Asset",
      extractor: "value",
      relationType: "reverse_direct",
      relationView: { space: "sp", externalId: "View", version: "v1" },
      relationLinkProperty: "asset",
      relationFilterCondition: "active",
    };
    const groups: RuleGroup[] = [
      {
        id: "g2",
        name: "Two",
        enabled: true,
        rules: [
          makeRule({
            id: "r1",
            name: "Rule",
            enabled: true,
            propertyBinding: [
              { space: "sp", version: "v1", property: "x", view: "Asset", extractor: "value" },
            ],
          }),
        ],
      },
      {
        id: "g1",
        name: "One",
        enabled: true,
        rules: [
          makeRule({
            id: "r2",
            name: "Rel",
            enabled: true,
            propertyBinding: [reverseBinding],
          }),
        ],
      },
    ];

    const key = buildRuleBindingsKey(groups);
    expect(key).toContain("g1/r2:");
    expect(key).toContain("rel=sp/View/v1:asset:fc=active");
    expect(key.indexOf("g1/")).toBeLessThan(key.indexOf("g2/"));
  });

  it("returns empty string for undefined rule groups", () => {
    expect(buildRuleBindingsKey(undefined)).toBe("");
  });

  it("omits filter segment when relationFilterCondition is absent", () => {
    const groups: RuleGroup[] = [
      makeRuleGroup({
        id: "g1",
        rules: [
          makeRule({
            id: "r1",
            propertyBinding: [
              {
                space: "sp",
                version: "v1",
                property: "workOrders",
                view: "RELATION",
                extractor: "METADATA",
                relationType: "reverse_direct",
                relationView: { space: "sp", externalId: "WorkOrder", version: "v1" },
                relationLinkProperty: "asset",
              },
            ],
          }),
        ],
      }),
    ];
    const key = buildRuleBindingsKey(groups);
    expect(key).toContain("rel=sp/WorkOrder/v1:asset");
    expect(key).not.toContain(":fc=");
  });
});

describe("buildRuleEvaluationQueryKey", () => {
  it("handles undefined blueprint with empty segments", () => {
    const key = buildRuleEvaluationQueryKey(undefined, null);
    expect(key[0]).toBe("all-assets");
    expect(key[1]).toBe("");
    expect(key[2]).toBe("0:");
    expect(key[3]).toBe("");
    expect(key[4]).toBe("{}");
  });

  it("includes shape count, bindings, and dm config segments", () => {
    const blueprint = makeBlueprint({
      shapeRuleGroups: { "shape-1": ["g1"] },
      ornateShapes: [
        {
          attrs: { id: "shape-1", type: "RECT" },
          className: "Shape",
          children: [],
        },
      ],
      ruleGroups: [
        {
          id: "g1",
          name: "Group",
          enabled: true,
          rules: [
            makeRule({
              id: "r1",
              name: "Rule",
              enabled: true,
              propertyBinding: [
                {
                  space: "sp",
                  version: "v1",
                  property: "status",
                  view: "Asset",
                  extractor: "value",
                },
              ],
            }),
          ],
        },
      ],
    });

    const key = buildRuleEvaluationQueryKey(blueprint, {
      Asset: { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
    });

    expect(key[0]).toBe("all-assets");
    expect(key[1]).toContain("shape-1=g1");
    expect(key[2]).toContain("1:shape-1");
    expect(key[3]).toContain("g1/r1:");
    expect(key[4]).toContain("CogniteAsset");
  });
});

describe("link signature in the evaluation key", () => {
  const shape = (attrs: Record<string, unknown>) => ({
    className: "Rect",
    attrs: { type: "RECT", ...attrs },
    children: [],
  });
  const withLink = (link: Record<string, unknown>) =>
    makeBlueprint({
      shapeRuleGroups: { a: ["g1"] },
      ornateShapes: [shape({ id: "a", ...link }), shape({ id: "b" })] as never,
    });

  it("changes when a shape is linked, re-linked or unlinked and nothing else does", () => {
    const key = (link: Record<string, unknown>) =>
      buildRuleEvaluationQueryKey(withLink(link), null);
    const unlinked = key({});
    const asset1 = key({ coreAssetExternalId: "asset-1" });
    expect(asset1).not.toEqual(unlinked);
    expect(key({ coreAssetExternalId: "asset-2" })).not.toEqual(asset1);
    expect(key({ coreTimeseriesExternalId: "asset-1", manualLink: "timeseries" })).toEqual(asset1);
    expect(key({ coreAssetExternalId: "asset-1", fill: "red" })).toEqual(asset1);
    expect(key({})).toEqual(unlinked);
  });

  it("is empty without links, so the key of a blueprint without links is unchanged", () => {
    expect(linkedResourcesSignature(undefined)).toBe("");
    expect(linkedResourcesSignature([shape({ id: "a" })] as never)).toBe("");
    expect(ruleEvalSourceSignature({ a: ["g1"] }, [shape({ id: "a" })] as never)).toBe("a=g1");
    expect(
      ruleEvalSourceSignature({ a: ["g1"] }, [
        shape({ id: "a", coreAssetExternalId: "x" }),
      ] as never)
    ).toBe("a=g1#a=x");
  });
});

describe("computeRuleEnabledSig", () => {
  it("encodes group, rule, and bundle enabled flags", () => {
    const sig = computeRuleEnabledSig(
      [
        {
          id: "g1",
          name: "G1",
          enabled: false,
          rules: [makeRule({ id: "r1", name: "R1", enabled: true, propertyBinding: [] })],
        },
      ],
      [{ id: "b1", name: "Bundle", enabled: false, ruleGroupIds: ["g1"] }]
    );
    expect(sig).toContain("g1:0:r1:1");
    expect(sig).toContain("b1:0");
  });
});

describe("hasNewRuleGroupsInSig", () => {
  it("returns false when both signatures are empty", () => {
    expect(hasNewRuleGroupsInSig("~", "~")).toBe(false);
  });

  it("returns true when a new group id appears in the sig", () => {
    const prev = computeRuleEnabledSig([{ id: "g1", name: "One", rules: [], enabled: true }], []);
    const next = computeRuleEnabledSig(
      [
        { id: "g1", name: "One", rules: [], enabled: true },
        { id: "g2", name: "Two", rules: [], enabled: true },
      ],
      []
    );
    expect(hasNewRuleGroupsInSig(prev, next)).toBe(true);
  });

  it("returns false when only enabled flags change", () => {
    const prev = computeRuleEnabledSig([{ id: "g1", name: "One", rules: [], enabled: false }], []);
    const next = computeRuleEnabledSig([{ id: "g1", name: "One", rules: [], enabled: true }], []);
    expect(hasNewRuleGroupsInSig(prev, next)).toBe(false);
  });
});

describe("ruleEvalFetchCacheHit", () => {
  const allMatch = {
    hasCachedData: true,
    bindingsKeyMatch: true,
    srgSigMatch: true,
    enabledSigMatch: true,
    dmKeyMatch: true,
  };

  it("returns false when dm config changes but bindings are unchanged", () => {
    expect(ruleEvalFetchCacheHit({ ...allMatch, dmKeyMatch: false })).toBe(false);
  });

  it("returns false when any cache segment mismatches", () => {
    expect(ruleEvalFetchCacheHit({ ...allMatch, bindingsKeyMatch: false })).toBe(false);
    expect(ruleEvalFetchCacheHit({ ...allMatch, srgSigMatch: false })).toBe(false);
    expect(ruleEvalFetchCacheHit({ ...allMatch, enabledSigMatch: false })).toBe(false);
    expect(ruleEvalFetchCacheHit({ ...allMatch, hasCachedData: false })).toBe(false);
  });

  it("returns true only when dm key matches along with other cache keys", () => {
    expect(ruleEvalFetchCacheHit(allMatch)).toBe(true);
  });
});

describe("ruleEvalDmConfigKey", () => {
  it("changes when app.json data model settings replace defaults", () => {
    const defaults = ruleEvalDmConfigKey({
      Asset: { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
    });
    const enterprise = ruleEvalDmConfigKey({
      Asset: { space: "sp_enterprise_read_only", externalId: "EnterpriseAsset", version: "v1" },
    });
    expect(defaults).not.toBe(enterprise);
  });
});

describe("resolveBlueprintRefForEval", () => {
  const base = makeBlueprintDefinition({
    ruleGroups: [makeRuleGroup({ id: "g1", name: "One", enabled: true })],
  });

  it("returns pending snapshot when recoil blueprint is undefined", () => {
    pendingRuleGraphSnapshotRef.current = base;
    expect(resolveBlueprintRefForEval(undefined, undefined)).toBe(base);
    pendingRuleGraphSnapshotRef.current = null;
  });

  it("keeps the live blueprint's own fields when sigs match the pending snapshot", () => {
    const recoil = { ...base, name: "Recoil" };
    pendingRuleGraphSnapshotRef.current = base;
    const resolved = resolveBlueprintRefForEval(recoil, undefined);
    expect(resolved?.name).toBe("Recoil");
    expect(resolved?.ruleGroups).toBe(base.ruleGroups);
    pendingRuleGraphSnapshotRef.current = null;
  });

  it("prefers pending structural blueprint when provided", () => {
    const pending = { ...base, name: "Pending" };
    const resolved = resolveBlueprintRefForEval(base, pending);
    expect(resolved?.ruleGroups).toBe(pending.ruleGroups);
  });

  it("uses pendingRuleGraphSnapshotRef when enabled sig differs from Recoil", () => {
    const recoilBp = {
      ...base,
      ruleGroups: [makeRuleGroup({ id: "g1", name: "One", enabled: false })],
    };
    const pendingBp = {
      ...base,
      ruleGroups: [makeRuleGroup({ id: "g1", name: "One", enabled: true })],
    };
    pendingRuleGraphSnapshotRef.current = pendingBp;
    expect(resolveBlueprintRefForEval(recoilBp, undefined)?.ruleGroups).toBe(pendingBp.ruleGroups);
    pendingRuleGraphSnapshotRef.current = null;
  });

  it("falls back to Recoil blueprint when sigs match", () => {
    pendingRuleGraphSnapshotRef.current = base;
    expect(resolveBlueprintRefForEval(base, undefined)).toBe(base);
    pendingRuleGraphSnapshotRef.current = null;
  });

  it("returns recoil blueprint when pending snapshot sig matches", () => {
    pendingRuleGraphSnapshotRef.current = base;
    expect(resolveBlueprintRefForEval(base, undefined)).toBe(base);
    pendingRuleGraphSnapshotRef.current = null;
  });
});

describe("computeRuleEnabledSig edge cases", () => {
  it("handles undefined rule groups and bundles", () => {
    expect(computeRuleEnabledSig(undefined, undefined)).toBe("~");
  });

  it("treats omitted enabled flags as enabled", () => {
    const sig = computeRuleEnabledSig(
      [
        {
          id: "g1",
          name: "G",
          rules: [{ id: "r1", type: "single", expression: "true", output: {} }],
        },
      ],
      [{ id: "b1", name: "B", ruleGroupIds: ["g1"] }]
    );
    expect(sig).toContain("g1:1:r1:1");
    expect(sig).toContain("b1:1");
  });

  it("encodes disabled rules inside enabled groups", () => {
    const sig = computeRuleEnabledSig(
      [
        makeRuleGroup({
          id: "g1",
          enabled: true,
          rules: [makeRule({ id: "r1", enabled: false, propertyBinding: [] })],
        }),
      ],
      []
    );
    expect(sig).toContain("r1:0");
  });
});

describe("ruleEvalDmConfigKey edge cases", () => {
  it("returns stable key for null and undefined config", () => {
    expect(ruleEvalDmConfigKey(null)).toBe("{}");
    expect(ruleEvalDmConfigKey(undefined)).toBe("{}");
  });
});

describe("pure eval helper exports", () => {
  it("getAdditiveOnlyBindingGroupIds returns null when prior key missing or entries removed", () => {
    expect(getAdditiveOnlyBindingGroupIds(null, "g1/r1:x")).toBeNull();
    expect(getAdditiveOnlyBindingGroupIds("g1/r1:x", "g2/r2:y")).toBeNull();
  });

  it("getAdditiveOnlyBindingGroupIds returns added group ids for purely additive keys", () => {
    const prior = "g1/r1:status@Asset/value";
    const current = `${prior};g2/r2:count@Asset/value`;
    const added = getAdditiveOnlyBindingGroupIds(prior, current);
    expect(added).toEqual(new Set(["g2"]));
  });

  it("mergeResourcesByExternalId dedupes by externalId", () => {
    const merged = mergeResourcesByExternalId(
      [{ externalId: "a", name: "old" }],
      [
        { externalId: "a", name: "new" },
        { externalId: "b", name: "two" },
      ]
    );
    expect(merged).toHaveLength(2);
    expect(merged.find((x) => x.externalId === "a")?.name).toBe("new");
  });

  it("mergeDatapointsSeries merges by externalId or numeric id", () => {
    const merged = mergeDatapointsSeries(
      [{ externalId: "ts-1", datapoints: [{ timestamp: new Date(1), value: 1 }] } as Datapoints],
      [{ id: 42, datapoints: [{ timestamp: new Date(2), value: 2 }] } as Datapoints]
    );
    expect(merged).toHaveLength(2);
  });

  it("mergeDatapointsSeries dedupes by numeric id when externalId is absent", () => {
    const merged = mergeDatapointsSeries(
      [{ id: 7, datapoints: [{ timestamp: new Date(1), value: 1 }] } as Datapoints],
      [{ id: 7, datapoints: [{ timestamp: new Date(2), value: 9 }] } as Datapoints]
    );
    expect(merged).toHaveLength(1);
    expect(merged[0]?.datapoints?.[0]?.value).toBe(9);
  });

  it("linkedShapeKeysFromBlueprint collects asset, timeseries, and file links", () => {
    const keys = linkedShapeKeysFromBlueprint(
      makeBlueprintDefinition({
        ornateShapes: [
          { className: "Rect", attrs: { id: "a", coreAssetExternalId: "asset-1" }, children: [] },
          {
            className: "Rect",
            attrs: { id: "t", coreTimeseriesExternalId: "ts-1" },
            children: [],
          },
          { className: "Rect", attrs: { id: "f", coreFileExternalId: "file-1" }, children: [] },
          {
            className: "Rect",
            attrs: { id: "r", fileReference: { externalId: "file-2" } },
            children: [],
          },
        ],
      })
    );
    expect(keys.has("a")).toBe(true);
    expect(keys.has("t")).toBe(true);
    expect(keys.has("f")).toBe(true);
    expect(keys.has("r")).toBe(true);
  });

  it("hasReverseRelationRules detects reverse_direct bindings", () => {
    expect(hasReverseRelationRules(makeBlueprintDefinition({ ruleGroups: [] }))).toBe(false);
    expect(
      hasReverseRelationRules(
        makeBlueprintDefinition({
          ruleGroups: [
            makeRuleGroup({
              rules: [
                makeRule({
                  propertyBinding: [
                    {
                      space: TEST_RELATION_SPACE,
                      view: "RELATION",
                      version: "v1",
                      property: "wo",
                      extractor: "METADATA",
                      relationType: "reverse_direct",
                      relationView: TEST_WORK_ORDER_VIEW,
                      relationLinkProperty: "asset",
                    },
                  ],
                }),
              ],
            }),
          ],
        })
      )
    ).toBe(true);
  });

  it("normalizeAttributeValue coerces numeric strings", () => {
    expect(normalizeAttributeValue("42")).toBe(42);
    expect(normalizeAttributeValue("n/a")).toBe("n/a");
  });

  it("isDatapointExtractor accepts common casings", () => {
    expect(isDatapointExtractor("CURRENT_VALUE")).toBe(true);
    expect(isDatapointExtractor("current-value")).toBe(true);
    expect(isDatapointExtractor("TIMESTAMP")).toBe(true);
    expect(isDatapointExtractor("NAME")).toBe(false);
  });

  it("isBindingForResource rejects incompatible view/resource pairs", () => {
    const view = (name: string) => ({ space: "cdf_cdm", view: name, version: "v1" });
    expect(isBindingForResource(view("CogniteTimeSeries"), "asset", undefined)).toBe(false);
    expect(isBindingForResource(view("CogniteAsset"), "timeseries", undefined)).toBe(false);
    expect(isBindingForResource(view("CogniteAsset"), "asset", undefined)).toBe(true);
    // A known kind (from the view's implements chain) wins over the name.
    const kinds = new Map([["cdf_cdm:CogniteAsset/v1", "timeseries" as const]]);
    expect(isBindingForResource(view("CogniteAsset"), "asset", kinds)).toBe(false);
    expect(isBindingForResource(view("CogniteAsset"), "timeseries", kinds)).toBe(true);
  });

  it("buildCandidateAssetViewReferences merges configured view with asset binding views", () => {
    const configured = { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" };
    const groups = [
      makeRuleGroup({
        rules: [
          makeRule({
            propertyBinding: [
              {
                space: "sp_enterprise_model",
                view: "Asset",
                version: "v1.0.2",
                property: "materialGroup",
                extractor: "NAME",
              },
            ],
          }),
        ],
      }),
    ];
    const refs = buildCandidateAssetViewReferences(configured, groups);
    expect(refs).toHaveLength(2);
    expect(refs[0]).toEqual(configured);
    expect(refs[1]).toEqual({
      space: "sp_enterprise_model",
      externalId: "Asset",
      version: "v1.0.2",
    });
  });

  it("bindingsReferencedInRuleExpression matches materialGroup when expression uses bracketed Material Group", () => {
    const binding: PropertyBinding = {
      space: "sp_enterprise_model",
      view: "Asset",
      version: "v1.0.2",
      property: "materialGroup",
      extractor: "NAME",
    };
    expect(bindingsReferencedInRuleExpression([binding], "materialGroup == Carbon Steel")).toEqual([
      binding,
    ]);
    expect(
      bindingsReferencedInRuleExpression([binding], "[Material Group] == Carbon Steel")
    ).toEqual([binding]);
    expect(
      bindingsReferencedInRuleExpression([binding], "otherProp == x", ["materialGroup"])
    ).toEqual([]);
  });

  it("buildParsedAttributesForRule supplies materialGroup for Metallurgy-style expressions", () => {
    const binding: PropertyBinding = {
      space: "sp_enterprise_model",
      view: "Asset",
      version: "v1.0.2",
      property: "materialGroup",
      extractor: "NAME",
    };
    const attrs = buildParsedAttributesForRule(
      [binding],
      "materialGroup == Carbon Steel",
      { [bindingValueKey(binding)]: "Carbon Steel" },
      ["materialGroup"]
    );
    expect(attrs.materialGroup).toBe("Carbon Steel");
    expect(evaluateRuleExpression("materialGroup == Carbon Steel", attrs, ["materialGroup"])).toBe(
      true
    );
  });

  it("buildParsedAttributesForRule does not alias unquoted single-letter comparison literals", () => {
    const binding: PropertyBinding = {
      space: "sp_enterprise_model",
      view: "Asset",
      version: "v1.0.2",
      property: "governingSheBasePof",
      extractor: "NAME",
    };
    const attrs = buildParsedAttributesForRule(
      [binding],
      "governingSheBasePof == E",
      { [bindingValueKey(binding)]: "A" },
      ["governingSheBasePof"]
    );
    expect(attrs.governingSheBasePof).toBe("A");
    expect(attrs.E).toBeUndefined();
    expect(evaluateRuleExpression("governingSheBasePof == E", attrs, ["governingSheBasePof"])).toBe(
      false
    );
  });

  it("buildParsedAttributesForRule evaluates Likelihood of Failure letter rules independently", () => {
    const binding: PropertyBinding = {
      space: "sp_enterprise_model",
      view: "Asset",
      version: "v1.0.2",
      property: "governingSheBasePof",
      extractor: "NAME",
    };
    const known = ["governingSheBasePof"];
    const attrsA = buildParsedAttributesForRule(
      [binding],
      "governingSheBasePof == A",
      { [bindingValueKey(binding)]: "A" },
      known
    );
    expect(evaluateRuleExpression("governingSheBasePof == A", attrsA, known)).toBe(true);
    expect(evaluateRuleExpression("governingSheBasePof == E", attrsA, known)).toBe(false);

    const attrsE = buildParsedAttributesForRule(
      [binding],
      "governingSheBasePof == E",
      { [bindingValueKey(binding)]: "E" },
      known
    );
    expect(evaluateRuleExpression("governingSheBasePof == E", attrsE, known)).toBe(true);
    expect(evaluateRuleExpression("governingSheBasePof == A", attrsE, known)).toBe(false);
  });

  it("buildParsedAttributesForRule treats quoted and unquoted letter literals equivalently", () => {
    const binding: PropertyBinding = {
      space: "sp_enterprise_model",
      view: "Asset",
      version: "v1.0.2",
      property: "governingSheBasePof",
      extractor: "NAME",
    };
    const known = ["governingSheBasePof"];
    const bindingValues = { [bindingValueKey(binding)]: "A" };
    const unquoted = buildParsedAttributesForRule(
      [binding],
      "governingSheBasePof == A",
      bindingValues,
      known
    );
    const quoted = buildParsedAttributesForRule(
      [binding],
      'governingSheBasePof == "A"',
      bindingValues,
      known
    );
    expect(evaluateRuleExpression("governingSheBasePof == A", unquoted, known)).toBe(
      evaluateRuleExpression('governingSheBasePof == "A"', quoted, known)
    );
    expect(evaluateRuleExpression("governingSheBasePof == A", unquoted, known)).toBe(true);
  });

  it("buildParsedAttributesForRule reads only the binding's own view (no plain-name fallback)", () => {
    const binding: PropertyBinding = {
      space: "sp_enterprise_model",
      view: "Asset",
      version: "v1.0.2",
      property: "materialGroup",
      extractor: "NAME",
    };
    const known = ["materialGroup"];
    // A plain property name, or the same property of another view, is never this binding's value.
    expect(
      buildParsedAttributesForRule(
        [binding],
        "materialGroup == Steel",
        { materialGroup: "Steel" },
        known
      )
    ).toEqual({});
    expect(
      buildParsedAttributesForRule(
        [binding],
        "materialGroup == Steel",
        { [bindingValueKey({ ...binding, view: "OtherAsset" })]: "Steel" },
        known
      )
    ).toEqual({});
  });

  it("bindingsReferencedInRuleExpression includes binding when expression uses display label brackets", () => {
    const binding: PropertyBinding = {
      space: "sp_enterprise_model",
      view: "Asset",
      version: "v1.0.2",
      property: "materialGroup",
      extractor: "NAME",
    };
    const refs = bindingsReferencedInRuleExpression(
      [binding],
      '[Material Group] == "Carbon Steel"',
      ["materialGroup"]
    );
    expect(refs).toHaveLength(1);
    expect(refs[0]?.property).toBe("materialGroup");
  });

  it("lookupPropertyBindingsForShape resolves alias keys from annotation composite ids", () => {
    const canonical = "mig:ann:abc123-shape-6084583";
    const parentKey = "6084583";
    const byShape = {
      [parentKey]: { materialGroup: "Carbon Steel" },
    };
    expect(lookupPropertyBindingsForShape(canonical, byShape)).toEqual({
      materialGroup: "Carbon Steel",
    });
    expect(expandShapeKeyAliases(canonical, undefined, Object.keys(byShape))).toContain(parentKey);
  });

  it("ruleGroupsForShape: untagged groups reach every asset, tagged ones only their tag", () => {
    const groups = [
      makeRuleGroup({
        id: "scalar",
        tags: [],
        rules: [
          makeRule({
            propertyBinding: [
              { space: "s", view: "CogniteAsset", version: "v1", property: "x", extractor: "v" },
            ],
          }),
        ],
      }),
      makeRuleGroup({
        id: "tagged",
        tags: ["ops"],
        rules: [
          makeRule({
            propertyBinding: [
              { space: "s", view: "CogniteAsset", version: "v1", property: "x", extractor: "v" },
            ],
          }),
        ],
      }),
      makeRuleGroup({
        id: "rel-only",
        rules: [
          makeRule({
            propertyBinding: [
              {
                space: TEST_RELATION_SPACE,
                view: "RELATION",
                version: "v1",
                property: "wo",
                extractor: "METADATA",
                relationType: "reverse_direct",
                relationView: TEST_WORK_ORDER_VIEW,
                relationLinkProperty: "asset",
              },
            ],
          }),
        ],
      }),
    ];
    const targeting = buildRuleTargeting({ ruleGroups: groups, ruleBundles: [] }, undefined);
    // Relation rules hang off assets: an untagged relation group reaches every asset too.
    expect(ruleGroupsForShape(targeting, { kind: "asset", externalId: "pump-1" }, [])).toEqual([
      "scalar",
      "rel-only",
    ]);
    expect(ruleGroupsForShape(targeting, { kind: "asset", externalId: "ops" }, [])).toEqual([
      "scalar",
      "tagged",
      "rel-only",
    ]);
    // A linked shape's stored assignments are not its scope.
    expect(
      ruleGroupsForShape(targeting, { kind: "asset", externalId: "pump-1" }, ["tagged"])
    ).toEqual(["scalar", "rel-only"]);
  });

  it("collectEnabledAssetScalarBindingPropertyKeys returns unique enabled scalar asset properties", () => {
    const keys = collectEnabledAssetScalarBindingPropertyKeys([
      makeRuleGroup({
        id: "metallurgy",
        name: "Metallurgy",
        enabled: true,
        rules: [
          makeRule({
            enabled: true,
            propertyBinding: [
              {
                space: "sp",
                view: "Asset",
                version: "v1",
                property: "materialGroup",
                extractor: "NAME",
              },
            ],
          }),
        ],
      }),
      makeRuleGroup({
        id: "off",
        enabled: false,
        rules: [
          makeRule({
            propertyBinding: [
              { space: "sp", view: "Asset", version: "v1", property: "ignored", extractor: "NAME" },
            ],
          }),
        ],
      }),
    ]);
    expect(keys).toEqual(["materialGroup"]);
  });

  it("ruleGroupsForShape keeps time series groups off asset shapes", () => {
    const groups = [
      makeRuleGroup({
        id: "ts-scalar",
        tags: [],
        rules: [
          makeRule({
            propertyBinding: [
              {
                space: "s",
                view: "CogniteTimeSeries",
                version: "v1",
                property: "latest_value",
                extractor: "CURRENT_VALUE",
              },
            ],
          }),
        ],
      }),
    ];
    const targeting = buildRuleTargeting({ ruleGroups: groups, ruleBundles: [] }, undefined);
    expect(ruleGroupsForShape(targeting, { kind: "asset", externalId: "a" }, [])).toEqual([]);
    expect(ruleGroupsForShape(targeting, { kind: "timeseries", externalId: "t" }, [])).toEqual([
      "ts-scalar",
    ]);
  });

  it("linkedAssetInstanceSpace prefers explicit coreAssetSpace over view space", () => {
    expect(linkedAssetInstanceSpace("sp_assets", "sp_view")).toBe("sp_assets");
    expect(linkedAssetInstanceSpace(undefined, "sp_view")).toBe("cdf_cdm");
    // A stored view space is kept as the lookup's starting point...
    expect(linkedAssetInstanceSpace("sp_view", "sp_view")).toBe("sp_view");
    // ...and is only read from when a node with data exists there; otherwise it is a placeholder.
    const viewSpaces = new Set(["sp_view"]);
    expect(chooseInstanceSpace("sp_view", undefined, viewSpaces).space).toBe("cdf_cdm");
    expect(
      chooseInstanceSpace("sp_view", [{ view: "v", spaces: ["sp_view"] }], viewSpaces).space
    ).toBe("sp_view");
    expect(
      chooseInstanceSpace("sp_view", [{ view: "v", spaces: ["sp_assets"] }], viewSpaces).space
    ).toBe("sp_assets");
  });

  it("getAdditiveOnlyBindingGroupIds returns null when no new entries are added", () => {
    const key = "g1/r1:status@Asset/value";
    expect(getAdditiveOnlyBindingGroupIds(key, key)).toBeNull();
  });

  it("shapeKeysAssignedToGroups maps shape keys to matching group ids", () => {
    const keys = shapeKeysAssignedToGroups(
      { "shape-1": ["g1", "g2"], "shape-2": ["g3"] },
      new Set(["g2"])
    );
    expect(keys.has("shape-1")).toBe(true);
    expect(keys.has("shape-2")).toBe(false);
  });

  it("mergeResourcesByExternalId skips items without externalId", () => {
    const merged = mergeResourcesByExternalId([{ name: "anon" }], [{ externalId: "a" }]);
    expect(merged).toHaveLength(1);
  });

  it("mergeDatapointsSeries skips entries without id keys", () => {
    const merged = mergeDatapointsSeries(
      [{ datapoints: [] } as unknown as Datapoints],
      [{ datapoints: [] } as unknown as Datapoints]
    );
    expect(merged).toHaveLength(0);
  });

  it("parsePropertyBindings returns empty object when bindings or values missing", () => {
    expect(parsePropertyBindings(undefined, { x: 1 })).toEqual({});
    expect(parsePropertyBindings([], { x: 1 })).toEqual({});
    expect(
      parsePropertyBindings(
        [{ space: "s", view: "A", version: "v1", property: "x", extractor: "v" }],
        undefined
      )
    ).toEqual({});
  });

  it("legacyKindFromViewName reads asset view names as assets", () => {
    expect(legacyKindFromViewName("CogniteAsset")).toBe("asset");
    expect(legacyKindFromViewName("EnterpriseAsset")).toBe("asset");
    expect(legacyKindFromViewName("CogniteTimeSeries")).toBe("timeseries");
  });

  it("linkedShapeKeysFromBlueprint skips shapes without ids", () => {
    const keys = linkedShapeKeysFromBlueprint(
      makeBlueprintDefinition({
        ornateShapes: [
          {
            className: "Rect",
            attrs: { coreAssetExternalId: "a1" } as unknown as import(
              "@/ornate/shapes/types"
            ).OrnateShapeConfig,
            children: [],
          },
        ],
      })
    );
    expect(keys.size).toBe(0);
  });

  it("hasReverseRelationRules returns false when relation metadata is incomplete", () => {
    expect(
      hasReverseRelationRules(
        makeBlueprintDefinition({
          ruleGroups: [
            makeRuleGroup({
              rules: [
                makeRule({
                  propertyBinding: [
                    {
                      space: "s",
                      view: "RELATION",
                      version: "v1",
                      property: "x",
                      extractor: "METADATA",
                      relationType: "reverse_direct",
                    },
                  ],
                }),
              ],
            }),
          ],
        })
      )
    ).toBe(false);
  });

  it("isVirtualLatestValueProperty recognizes synthetic latest value keys", () => {
    expect(isVirtualLatestValueProperty("latest_value")).toBe(true);
    expect(isVirtualLatestValueProperty("__latest_value__")).toBe(true);
    expect(isVirtualLatestValueProperty("criticalRisk")).toBe(false);
  });

  it("legacyKindFromViewName matches time series view names case-insensitively", () => {
    expect(legacyKindFromViewName("CogniteTimeSeries")).toBe("timeseries");
    expect(legacyKindFromViewName("custom_timeseries_view")).toBe("timeseries");
    expect(legacyKindFromViewName("CogniteAsset")).toBe("asset");
  });

  it("parsePropertyBindings maps binding values and skips undefined", () => {
    const bindings: PropertyBinding[] = [
      { space: "s", view: "A", version: "v1", property: "x", extractor: "v" },
      { space: "s", view: "A", version: "v1", property: "y", extractor: "v" },
    ];
    const out = parsePropertyBindings(bindings, {
      [bindingValueKey(bindings[0])]: "3",
      [bindingValueKey(bindings[1])]: undefined,
    } as unknown as Record<string, string | number>);
    expect(out).toEqual({ x: 3 });
    // Values are only found under the view-qualified key.
    expect(parsePropertyBindings(bindings, { x: "3" })).toEqual({});
  });

  it("isBindingForResource accepts timeseries bindings for timeseries resources", () => {
    const binding = (view: string) => ({ space: "s", view, version: "v1" });
    expect(isBindingForResource(binding("CogniteTimeSeries"), "timeseries", undefined)).toBe(true);
    // A custom view whose name says nothing is a time series view when its kind says so.
    const kinds = new Map([["s:custom_ts_view/v1", "timeseries" as const]]);
    expect(isBindingForResource(binding("custom_ts_view"), "timeseries", kinds)).toBe(true);
    expect(isBindingForResource(binding("custom_ts_view"), "asset", kinds)).toBe(false);
  });

  it("isDatapointExtractor rejects unknown extractors", () => {
    expect(isDatapointExtractor("METADATA")).toBe(false);
    expect(isDatapointExtractor(undefined)).toBe(false);
  });

  it("mergeResourcesByExternalId keeps prior entry when next lacks externalId", () => {
    const merged = mergeResourcesByExternalId(
      [{ externalId: "a", name: "keep" }],
      [{ name: "drop" } as never]
    );
    expect(merged).toHaveLength(1);
    expect(merged[0]?.name).toBe("keep");
  });

  it("linkedAssetInstanceSpace returns cdf_cdm when only view space is provided", () => {
    expect(linkedAssetInstanceSpace(undefined, undefined)).toBe("cdf_cdm");
  });
});
function evalBlueprint(overrides: Partial<BlueprintDefinition> = {}): BlueprintDefinition {
  return makeBlueprintDefinition({
    externalId: "bp-eval-1",
    ornateShapes: [
      {
        className: "Rect",
        attrs: {
          id: "shape-asset",
          coreAssetExternalId: "asset-1",
          coreAssetName: "Pump A",
          coreAssetSpace: "cdf_cdm",
        },
        children: [],
      },
    ],
    shapeRuleGroups: { "shape-asset": ["rg-asset"] },
    ruleGroups: [
      makeRuleGroup({
        id: "rg-asset",
        name: "Asset Risk",
        enabled: true,
        rules: [
          makeRule({
            id: "r1",
            expression: "criticalRisk > 5",
            output: { fill: "#ef4444" },
            propertyBinding: [
              {
                space: "cdf_cdm",
                view: "CogniteAsset",
                version: "v1",
                property: "criticalRisk",
                extractor: "CURRENT_VALUE",
              },
            ],
          }),
        ],
      }),
    ],
    ...overrides,
  });
}

function relationEvalBlueprint(): BlueprintDefinition {
  return evalBlueprint({
    ruleGroups: [
      makeRuleGroup({
        id: "rg-rel",
        name: "Work Orders",
        enabled: true,
        rules: [
          makeRule({
            id: "r-rel",
            expression: "workOrders_count > 0",
            output: { fill: "#ef4444" },
            propertyBinding: [
              {
                space: TEST_RELATION_SPACE,
                view: "RELATION",
                version: "v1",
                property: "workOrders",
                extractor: "METADATA",
                relationType: "reverse_direct",
                relationView: TEST_WORK_ORDER_VIEW,
                relationLinkProperty: "asset",
              },
            ],
          }),
        ],
      }),
    ],
    shapeRuleGroups: { "shape-asset": ["rg-rel"] },
  });
}

type PrefetchRef = { space: string; externalId: string; resourceType: "asset" };

/** The groups the evaluation gives each shape (rule targeting over its link). */
function groupsForShapeOf(bp: BlueprintDefinition, linkedRefs: ReadonlyMap<string, PrefetchRef>) {
  return (shapeKey: string) =>
    resolveEvalRuleGroupIdsForShape(shapeKey, {
      blueprint: bp,
      effectiveShapeRuleGroups: bp.shapeRuleGroups ?? {},
      stage: undefined,
      targeting: buildRuleTargeting(bp, undefined),
      linkedRefByShapeKey: linkedRefs,
    });
}

describe("executeRelationPrefetch", () => {
  beforeEach(() => {
    vi.clearAllMocks();
    fetchRelationReverseBatchCached.mockResolvedValue(new Map());
  });

  it("batch-fetches relation data and populates per-shape and dedupe caches", async () => {
    const queryClient = new (await import("@tanstack/react-query")).QueryClient();
    const client = createMockCogniteClient();
    const relationDataCacheRef = { current: new Map() };
    const relationDataByDedupeRef = { current: new Map() };
    const evalResultCacheRef = { current: new Map([["seed", { sig: "s", output: [] }]]) };
    const blueprintRef = { current: relationEvalBlueprint() };

    fetchRelationReverseBatchCached.mockResolvedValue(
      new Map([["cdf_cdm/asset-1", { instances: [{ externalId: "wo-1" }] }]])
    );

    const shapeLinkedRef = new Map<string, PrefetchRef>([
      ["shape-asset", { space: "cdf_cdm", externalId: "asset-1", resourceType: "asset" }],
    ]);
    await executeRelationPrefetch({
      queryClient,
      bp: blueprintRef.current,
      client,
      shapeLinkedRef,
      ruleGroups: blueprintRef.current.ruleGroups ?? [],
      shapeRuleGroups: blueprintRef.current.shapeRuleGroups,
      allPrefetchShapeKeys: new Set(["shape-asset"]),
      ruleGroupIdsForShape: groupsForShapeOf(blueprintRef.current, shapeLinkedRef),
      skipAssignmentCheck: true,
      relationDataCacheRef,
      relationDataByDedupeRef,
      evalResultCacheRef,
      blueprintRef,
      isGroupSuppressedInPass: () => false,
      currentBlueprintId: blueprintRef.current.externalId,
    });

    expect(fetchRelationReverseBatchCached).toHaveBeenCalled();
    expect(relationDataCacheRef.current.size).toBeGreaterThan(0);
    expect(relationDataByDedupeRef.current.size).toBeGreaterThan(0);
    expect(evalResultCacheRef.current.size).toBe(0);
  });

  it("reuses dedupe cache entries for additional shape keys", async () => {
    const queryClient = new (await import("@tanstack/react-query")).QueryClient();
    const client = createMockCogniteClient();
    const bp = relationEvalBlueprint();
    const relationDataCacheRef = { current: new Map() };
    const relationDataByDedupeRef = { current: new Map() };
    const evalResultCacheRef = { current: new Map() };
    const blueprintRef = { current: bp };

    fetchRelationReverseBatchCached.mockResolvedValue(
      new Map([["cdf_cdm/asset-1", { instances: [{ externalId: "wo-cached" }] }]])
    );

    const firstRefs = new Map<string, PrefetchRef>([
      ["shape-asset", { space: "cdf_cdm", externalId: "asset-1", resourceType: "asset" }],
    ]);
    const baseParams = {
      queryClient,
      bp,
      client,
      shapeLinkedRef: firstRefs,
      ruleGroups: bp.ruleGroups ?? [],
      shapeRuleGroups: bp.shapeRuleGroups,
      allPrefetchShapeKeys: new Set(["shape-asset"]),
      ruleGroupIdsForShape: groupsForShapeOf(bp, firstRefs),
      skipAssignmentCheck: false,
      relationDataCacheRef,
      relationDataByDedupeRef,
      evalResultCacheRef,
      blueprintRef,
      isGroupSuppressedInPass: () => false,
      currentBlueprintId: bp.externalId,
    };

    await executeRelationPrefetch(baseParams);
    expect(fetchRelationReverseBatchCached).toHaveBeenCalledTimes(1);
    fetchRelationReverseBatchCached.mockClear();

    const secondRefs = new Map<string, PrefetchRef>([
      ["shape-b", { space: "cdf_cdm", externalId: "asset-1", resourceType: "asset" }],
    ]);
    await executeRelationPrefetch({
      ...baseParams,
      shapeLinkedRef: secondRefs,
      shapeRuleGroups: { ...bp.shapeRuleGroups, "shape-b": ["rg-rel"] },
      allPrefetchShapeKeys: new Set(["shape-b"]),
      ruleGroupIdsForShape: groupsForShapeOf(bp, secondRefs),
    });

    expect(fetchRelationReverseBatchCached).not.toHaveBeenCalled();
    expect(relationDataCacheRef.current.size).toBeGreaterThan(0);
  });

  it("returns early when no relation bindings or client are available", async () => {
    const queryClient = new (await import("@tanstack/react-query")).QueryClient();
    await executeRelationPrefetch({
      queryClient,
      bp: evalBlueprint(),
      client: null,
      shapeLinkedRef: new Map(),
      ruleGroups: [],
      shapeRuleGroups: {},
      allPrefetchShapeKeys: new Set(),
      ruleGroupIdsForShape: () => [],
      relationDataCacheRef: { current: new Map() },
      relationDataByDedupeRef: { current: new Map() },
      evalResultCacheRef: { current: new Map() },
      blueprintRef: { current: undefined },
      isGroupSuppressedInPass: () => false,
      currentBlueprintId: "bp",
    });
    expect(fetchRelationReverseBatchCached).not.toHaveBeenCalled();
  });
});

describe("getAdditiveOnlyBindingGroupIds edge cases", () => {
  it("returns only newly added group ids between binding keys", () => {
    expect(getAdditiveOnlyBindingGroupIds("g1/a;g2/b", "g1/a;g2/b;g3/c")).toEqual(new Set(["g3"]));
    expect(getAdditiveOnlyBindingGroupIds("g1/a", "g1/a")).toBeNull();
  });
});

describe("rule targeting of untagged groups", () => {
  it("gives every asset the untagged asset groups and every time series the untagged time series groups", () => {
    const groups = [
      makeRuleGroup({
        id: "g-scalar",
        rules: [
          makeRule({
            propertyBinding: [
              {
                space: "cdf_cdm",
                view: "CogniteAsset",
                version: "v1",
                property: "criticalRisk",
                extractor: "CURRENT_VALUE",
              },
            ],
          }),
        ],
      }),
      makeRuleGroup({
        id: "g-ts",
        rules: [
          makeRule({
            propertyBinding: [
              {
                space: "cdf_cdm",
                view: "CogniteTimeSeries",
                version: "v1",
                property: "latest_value",
                extractor: "CURRENT_VALUE",
              },
            ],
          }),
        ],
      }),
    ];
    const targeting = buildRuleTargeting({ ruleGroups: groups, ruleBundles: [] }, undefined);
    expect(ruleGroupsForShape(targeting, { kind: "asset", externalId: "any" }, [])).toEqual([
      "g-scalar",
    ]);
    expect(ruleGroupsForShape(targeting, { kind: "timeseries", externalId: "any" }, [])).toEqual([
      "g-ts",
    ]);
  });
});

describe("mergeDatapointsSeries edge cases", () => {
  it("replaces prior series when incoming list has the same external id", () => {
    const merged = mergeDatapointsSeries(
      [{ id: 1, externalId: "ts-1", datapoints: [{ value: 1, timestamp: 1 }] } as never],
      [{ id: 1, externalId: "ts-1", datapoints: [{ value: 2, timestamp: 2 }] } as never]
    );
    expect(merged).toHaveLength(1);
    expect(merged[0].datapoints).toEqual([{ value: 2, timestamp: 2 }]);
  });

  it("returns prior series when incoming list is empty", () => {
    const prior = [
      { id: 1, externalId: "ts-1", datapoints: [{ value: 1, timestamp: 1 }] } as never,
    ];
    expect(mergeDatapointsSeries(prior, [])).toEqual(prior);
  });
});

describe("normalizeAttributeValue additional branches", () => {
  it("keeps booleans, coerces numeric strings and treats blank text as missing", () => {
    expect(normalizeAttributeValue(false)).toBe(false);
    expect(normalizeAttributeValue(true)).toBe(true);
    expect(normalizeAttributeValue(" 7 ")).toBe(7);
    expect(normalizeAttributeValue("")).toBeUndefined();
    expect(normalizeAttributeValue("   ")).toBeUndefined();
    expect(normalizeAttributeValue(Number.NaN)).toBeUndefined();
    expect(normalizeAttributeValue("not-a-number")).toBe("not-a-number");
  });
});

describe("countUniqueLinkedAssetRefs", () => {
  it("counts unique asset space/externalId pairs", () => {
    const shapeLinkedRef = new Map([
      ["a", { space: "s1", externalId: "asset-1", resourceType: "asset" as const }],
      ["b", { space: "s1", externalId: "asset-1", resourceType: "asset" as const }],
      ["c", { space: "s2", externalId: "asset-2", resourceType: "asset" as const }],
      ["d", { space: "s1", externalId: "ts-1", resourceType: "timeseries" as const }],
    ]);
    expect(countUniqueLinkedAssetRefs(shapeLinkedRef)).toBe(2);
  });

  it("exports eager prefetch cap constant", () => {
    expect(EAGER_RELATION_PREFETCH_MAX_UNIQUE_ASSETS).toBeGreaterThan(0);
  });
});

describe("executeRelationPrefetch navigator gate", () => {
  it("skips network when navigator interaction is paused", async () => {
    const { extendNavigatorInteractionPause } = await import(
      "@/Blueprint/Navigator/navigator-interaction-gate"
    );
    extendNavigatorInteractionPause();

    const queryClient = new (await import("@tanstack/react-query")).QueryClient();
    const client = createMockCogniteClient();
    const bp = relationEvalBlueprint();
    const relationDataCacheRef = { current: new Map() };
    const relationDataByDedupeRef = { current: new Map() };
    const evalResultCacheRef = { current: new Map() };
    const blueprintRef = { current: bp };

    const shapeLinkedRef = new Map<string, PrefetchRef>([
      ["shape-asset", { space: "cdf_cdm", externalId: "asset-1", resourceType: "asset" }],
    ]);
    await executeRelationPrefetch({
      queryClient,
      bp,
      client,
      shapeLinkedRef,
      ruleGroups: bp.ruleGroups ?? [],
      shapeRuleGroups: bp.shapeRuleGroups,
      allPrefetchShapeKeys: new Set(["shape-asset"]),
      ruleGroupIdsForShape: groupsForShapeOf(bp, shapeLinkedRef),
      skipAssignmentCheck: true,
      relationDataCacheRef,
      relationDataByDedupeRef,
      evalResultCacheRef,
      blueprintRef,
      isGroupSuppressedInPass: () => false,
      currentBlueprintId: bp.externalId,
    });

    expect(fetchRelationReverseBatchCached).not.toHaveBeenCalled();
  });
});

describe("RULE_EVAL_STAGE_HYDRATED_EVENT", () => {
  it("exports stage hydrated event constant", () => {
    expect(RULE_EVAL_STAGE_HYDRATED_EVENT).toBe("rule-eval-stage-hydrated");
  });
});

describe("computeAttributeDataContentSig", () => {
  it("returns empty string for undefined data", () => {
    expect(computeAttributeDataContentSig(undefined)).toBe("");
  });

  it("produces deterministic signature from propertyBindingsByShape", () => {
    const data1: AttributeData = {
      assets: [],
      timeseries: [],
      datapoints: [],
      propertyBindingsByShape: {
        "shape-1": { temp: 25, pressure: 100 },
        "shape-2": { level: 5 },
      },
    };
    const data2: AttributeData = {
      assets: [],
      timeseries: [],
      datapoints: [],
      propertyBindingsByShape: {
        "shape-2": { level: 5 },
        "shape-1": { pressure: 100, temp: 25 },
      },
    };
    expect(computeAttributeDataContentSig(data1)).toBe(computeAttributeDataContentSig(data2));
  });

  it("changes signature when property binding values change", () => {
    const data1: AttributeData = {
      assets: [],
      timeseries: [],
      datapoints: [],
      propertyBindingsByShape: {
        "shape-1": { temp: 25 },
      },
    };
    const data2: AttributeData = {
      assets: [],
      timeseries: [],
      datapoints: [],
      propertyBindingsByShape: {
        "shape-1": { temp: 30 },
      },
    };
    expect(computeAttributeDataContentSig(data1)).not.toBe(computeAttributeDataContentSig(data2));
  });

  it("incorporates datapoints into signature", () => {
    const data1: AttributeData = {
      assets: [],
      timeseries: [],
      datapoints: [
        {
          id: 1,
          externalId: "ts-1",
          isString: false,
          datapoints: [{ timestamp: new Date(1000), value: 50 }],
        },
      ],
    };
    const data2: AttributeData = {
      assets: [],
      timeseries: [],
      datapoints: [
        {
          id: 1,
          externalId: "ts-1",
          isString: false,
          datapoints: [{ timestamp: new Date(2000), value: 50 }],
        },
      ],
    };
    expect(computeAttributeDataContentSig(data1)).not.toBe(computeAttributeDataContentSig(data2));
  });
});

describe("hasNewPropertyBindingShapeKeys", () => {
  it("returns false if newData has no propertyBindingsByShape", () => {
    expect(hasNewPropertyBindingShapeKeys(new Set(["shape-1"]), undefined)).toBe(false);
    expect(
      hasNewPropertyBindingShapeKeys(new Set(["shape-1"]), {
        assets: [],
        timeseries: [],
        datapoints: [],
      })
    ).toBe(false);
  });

  it("returns true if lastPassShapeKeys is empty or null and newData has keys", () => {
    const data: AttributeData = {
      assets: [],
      timeseries: [],
      datapoints: [],
      propertyBindingsByShape: { "shape-1": { temp: 20 } },
    };
    expect(hasNewPropertyBindingShapeKeys(null, data)).toBe(true);
    expect(hasNewPropertyBindingShapeKeys(new Set(), data)).toBe(true);
  });

  it("returns true if newData contains a key not present in lastPassShapeKeys", () => {
    const data: AttributeData = {
      assets: [],
      timeseries: [],
      datapoints: [],
      propertyBindingsByShape: { "shape-1": { temp: 20 }, "shape-2": { temp: 30 } },
    };
    expect(hasNewPropertyBindingShapeKeys(new Set(["shape-1"]), data)).toBe(true);
  });

  it("returns false if all keys in newData were present in lastPassShapeKeys", () => {
    const data: AttributeData = {
      assets: [],
      timeseries: [],
      datapoints: [],
      propertyBindingsByShape: { "shape-1": { temp: 20 } },
    };
    expect(hasNewPropertyBindingShapeKeys(new Set(["shape-1", "shape-2"]), data)).toBe(false);
  });
});

describe("withUnevaluatedResultsCleared", () => {
  const fill = [{ id: "g1", fill: "red" }];

  it("clears previously painted keys the full pass did not evaluate", () => {
    const merged = withUnevaluatedResultsCleared({ a: fill }, new Set(["a", "errored"]), [
      { a: fill, gone: fill, errored: fill, empty: [] },
      { pendingGone: fill },
    ]);
    expect(merged).toEqual({ a: fill, gone: [], pendingGone: [] });
  });

  it("returns the same outputs object when nothing needs clearing", () => {
    const outputs = { a: fill };
    expect(withUnevaluatedResultsCleared(outputs, new Set(["a"]), [{ a: fill }, null])).toBe(
      outputs
    );
  });
});

describe("undo rules paint span", () => {
  it("records once, when a restored shape is painted", () => {
    const measure = vi.spyOn(performance, "measure");
    startUndoRulesPaintSpan(["a", "b"]);
    endUndoRulesPaintSpan(["other"]);
    expect(measure).not.toHaveBeenCalledWith("bp:undo:rules-painted", expect.anything());
    endUndoRulesPaintSpan(new Set(["b"]));
    endUndoRulesPaintSpan(["a"]);
    const recorded = measure.mock.calls.filter(([name]) => name === "bp:undo:rules-painted");
    expect(recorded).toHaveLength(1);
    measure.mockRestore();
  });
});

describe("retainRemovedShapeBindings", () => {
  const values = { level: 5 };

  it("keeps values of removed shapes for the TTL, keyed from when they were first kept", () => {
    const retainedSince = new Map<string, number>();
    const prior = { deleted: values, live: values };
    const first = retainRemovedShapeBindings({
      prior,
      fresh: { live: { level: 6 } },
      presentKeys: new Set(["live"]),
      retainedSince,
      now: 1_000,
      ttlMs: 100,
    });
    expect(first).toEqual({ live: { level: 6 }, deleted: values });
    expect(retainedSince.get("deleted")).toBe(1_000);

    const second = retainRemovedShapeBindings({
      prior: first,
      fresh: {},
      presentKeys: new Set(["live"]),
      retainedSince,
      now: 1_050,
      ttlMs: 100,
    });
    expect(second).toEqual({ deleted: values });
    expect(retainedSince.get("deleted")).toBe(1_000);

    const expired = retainRemovedShapeBindings({
      prior: second,
      fresh: {},
      presentKeys: new Set(),
      retainedSince,
      now: 1_100,
      ttlMs: 100,
    });
    expect(expired).toEqual({});
    expect(retainedSince.size).toBe(0);
  });

  it("does not keep stale values for a shape that is still present but no longer linked", () => {
    const retainedSince = new Map<string, number>();
    expect(
      retainRemovedShapeBindings({
        prior: { unlinked: values },
        fresh: {},
        presentKeys: new Set(["unlinked"]),
        retainedSince,
        now: 0,
      })
    ).toEqual({});
    expect(retainedSince.size).toBe(0);
  });
});

describe("unresolvedHydratedShapeKeys", () => {
  const data = {
    assets: [],
    timeseries: [],
    datapoints: [],
    propertyBindingsByShape: { known: { level: 1 } },
  };

  it("returns assigned hydrated keys the last fetch has no values for, once", () => {
    const srg = { known: ["g1"], fresh: ["g1"], unassigned: [] };
    expect(
      unresolvedHydratedShapeKeys(["known", "fresh", "unassigned", "other"], srg, data, new Set())
    ).toEqual(["fresh"]);
    expect(unresolvedHydratedShapeKeys(["fresh"], srg, data, new Set(["fresh"]))).toEqual([]);
    expect(unresolvedHydratedShapeKeys(undefined, srg, data, new Set())).toEqual([]);
    expect(unresolvedHydratedShapeKeys(["fresh"], srg, null, new Set())).toEqual([]);
  });

  it("also returns linked shapes without an entry of their own (bulk-apply groups reach them)", () => {
    const linked = new Set(["fresh-linked", "known"]);
    expect(
      unresolvedHydratedShapeKeys(["fresh-linked", "known", "plain"], {}, data, new Set(), linked)
    ).toEqual(["fresh-linked"]);
    expect(
      unresolvedHydratedShapeKeys(["fresh-linked"], {}, data, new Set(["fresh-linked"]), linked)
    ).toEqual([]);
  });
});

describe("resolveEvalRuleGroupIdsForShape", () => {
  const assetRule = makeRule({
    propertyBinding: [
      { space: "cdf_cdm", view: "CogniteAsset", version: "v1", property: "risk" },
    ] as never,
  });
  const tsRule = makeRule({
    propertyBinding: [
      { space: "cdf_cdm", view: "CogniteTimeSeries", version: "v1", property: "latest_value" },
    ] as never,
  });
  const blueprint = makeBlueprint({
    ornateShapes: [
      {
        className: "Rect",
        attrs: {
          id: "drawn-1",
          type: "RECT",
          name: "drawing",
          userGenerated: true,
          coreAssetExternalId: "pump-1",
        },
        children: [],
      },
      {
        className: "Rect",
        attrs: { id: "chip-1", type: "RECT", coreTimeseriesExternalId: "ts-1" },
        children: [],
      },
    ],
    ruleGroups: [
      makeRuleGroup({ id: "rg-sheet", tags: [], rules: [assetRule] }),
      makeRuleGroup({ id: "rg-pump", tags: ["pump-1"], rules: [assetRule] }),
      makeRuleGroup({ id: "rg-other", tags: ["pump-2"], rules: [assetRule] }),
      makeRuleGroup({ id: "rg-bulk", tags: ["pump-2"], rules: [assetRule] }),
      makeRuleGroup({ id: "rg-ts", tags: ["ts-1"], rules: [tsRule] }),
      makeRuleGroup({ id: "rg-ts-all", tags: [], rules: [tsRule] }),
    ],
    ruleBundles: [
      { id: "b-bulk", name: "Bulk", enabled: true, bulkApply: true, ruleGroupIds: ["rg-bulk"] },
    ],
  });
  const context = {
    blueprint,
    effectiveShapeRuleGroups: {} as Record<string, string[]>,
    stage: undefined,
    targeting: buildRuleTargeting(blueprint, undefined),
    linkedRefByShapeKey: new Map([
      ["drawn-1", { resourceType: "asset" as const, externalId: "pump-1" }],
      ["chip-1", { resourceType: "timeseries" as const, externalId: "ts-1" }],
    ]),
  };

  it("gives a drawing linked to an asset its untagged, tagged and bulk-apply asset groups", () => {
    expect(resolveEvalRuleGroupIdsForShape("drawn-1", context)).toEqual([
      "rg-sheet",
      "rg-pump",
      "rg-bulk",
    ]);
  });

  it("gives time series shapes the time series groups their scope includes, not stored ones", () => {
    expect(
      resolveEvalRuleGroupIdsForShape("chip-1", {
        ...context,
        effectiveShapeRuleGroups: { "chip-1": ["rg-sheet"] },
      })
    ).toEqual(["rg-ts", "rg-ts-all"]);
  });

  it("evaluates unlinked shapes with their explicit groups only", () => {
    expect(
      resolveEvalRuleGroupIdsForShape("plain", {
        ...context,
        effectiveShapeRuleGroups: { plain: ["rg-sheet", "rg-deleted"] },
      })
    ).toEqual(["rg-sheet"]);
  });
});

describe("link overrides", () => {
  const shapes = [
    { className: "Rect", attrs: { id: "s1", coreAssetExternalId: "A1" }, children: [] },
    { className: "Rect", attrs: { id: "s2" }, children: [] },
  ] as never;

  it("reads the link from shape attrs", () => {
    expect(linkOverrideFromAttrs({})).toBeNull();
    expect(linkOverrideFromAttrs({ coreAssetExternalId: "A", coreAssetSpace: "sp" })).toEqual({
      resourceType: "asset",
      externalId: "A",
      space: "sp",
    });
    expect(linkOverrideFromAttrs({ coreTimeseriesExternalId: "T" })).toEqual({
      resourceType: "timeseries",
      externalId: "T",
      space: undefined,
    });
  });

  it("links, relinks and unlinks over a stale blueprint, and drops overrides the blueprint matches", () => {
    const refs = new Map<
      string,
      { space: string; externalId: string; resourceType: "asset" | "timeseries" | "file" }
    >([["s1", { space: "x", externalId: "A1", resourceType: "asset" }]]);
    const overrides = new Map([
      ["s1", null],
      ["s2", { resourceType: "timeseries" as const, externalId: "T9" }],
    ]);
    applyLinkOverrides(refs, overrides, shapes, { assetSpace: "a", tsSpace: "t" });
    expect(refs.has("s1")).toBe(false);
    expect(refs.get("s2")).toEqual({ externalId: "T9", space: "t", resourceType: "timeseries" });
    expect(overrides.size).toBe(2);

    const caughtUp = new Map([["s1", { resourceType: "asset" as const, externalId: "A1" }]]);
    applyLinkOverrides(new Map(), caughtUp, shapes, {});
    expect(caughtUp.size).toBe(0);
  });
});

describe("link seeds", () => {
  type Ref = { space: string; externalId: string; resourceType: "asset" | "timeseries" };
  const asset = (externalId: string, space = "space-a"): Ref => ({
    space,
    externalId,
    resourceType: "asset",
  });
  const data: AttributeData = {
    assets: [],
    timeseries: [],
    datapoints: [],
    propertyBindingsByShape: { donor: { risk: 9 }, empty: {}, other: { risk: 1 } },
  };
  const linkedRefs = new Map<string, Ref>([
    ["empty", asset("a1")],
    ["donor", asset("a1", "resolved-space")],
    ["other", asset("a2")],
    ["ts", { space: "s", externalId: "a1", resourceType: "timeseries" as const }],
  ]);
  const link = (externalId: string) => ({ resourceType: "asset" as const, externalId });

  describe("seedBindingsFromSameResource", () => {
    it("takes the values and resolved instance of another shape on the same asset", () => {
      const seed = seedBindingsFromSameResource({
        shapeKey: "new",
        link: link("a1"),
        data,
        linkedRefs,
        requiredProperties: ["risk"],
      });
      expect(seed).toEqual({ bindings: { risk: 9 }, linkedRef: asset("a1", "resolved-space") });
      expect(seed?.bindings).not.toBe(data.propertyBindingsByShape?.donor);
    });

    it("has nothing for an asset no other shape uses, for time series and for unlinks", () => {
      const input = { shapeKey: "new", data, linkedRefs, requiredProperties: ["risk"] };
      expect(seedBindingsFromSameResource({ ...input, link: link("a3") })).toBeUndefined();
      expect(seedBindingsFromSameResource({ ...input, link: null })).toBeUndefined();
      expect(
        seedBindingsFromSameResource({
          ...input,
          link: { resourceType: "timeseries", externalId: "a1" },
        })
      ).toBeUndefined();
      expect(
        seedBindingsFromSameResource({
          shapeKey: "new",
          link: link("a1"),
          data: null,
          linkedRefs,
          requiredProperties: ["risk"],
        })
      ).toBeUndefined();
    });

    it("never takes the shape's own values", () => {
      expect(
        seedBindingsFromSameResource({
          shapeKey: "donor",
          link: link("a1"),
          data,
          linkedRefs,
          requiredProperties: ["risk"],
        })
      ).toBeUndefined();
    });

    it("does not seed when the donor's values miss a property the new shape's rules need", () => {
      const input = { shapeKey: "new", data, linkedRefs, link: link("a1") };
      expect(seedBindingsFromSameResource({ ...input, requiredProperties: ["risk", "age"] })).toBe(
        undefined
      );
      expect(seedBindingsFromSameResource({ ...input, requiredProperties: null })).toBe(undefined);
      expect(seedBindingsFromSameResource({ ...input, requiredProperties: [] })?.bindings).toEqual({
        risk: 9,
      });
    });

    it("prefers a donor in the link's space and never takes one from another space", () => {
      const refs = new Map<string, Ref>([
        ["other-space", asset("a1", "space-b")],
        ["same-space", asset("a1", "space-a")],
      ]);
      const both: AttributeData = {
        ...data,
        propertyBindingsByShape: { "other-space": { risk: 1 }, "same-space": { risk: 2 } },
      };
      const input = { shapeKey: "new", data: both, requiredProperties: ["risk"] };
      const linkA = { resourceType: "asset" as const, externalId: "a1", space: "space-a" };
      expect(
        seedBindingsFromSameResource({ ...input, link: linkA, linkedRefs: refs })?.linkedRef.space
      ).toBe("space-a");
      const onlyB = new Map([["other-space", asset("a1", "space-b")]]);
      expect(
        seedBindingsFromSameResource({ ...input, link: linkA, linkedRefs: onlyB })
      ).toBeUndefined();
    });
  });

  describe("requiredAssetBindingProperties", () => {
    const rule = (property: string, extra: object = {}, view = "CogniteAsset") =>
      makeRule({
        id: property,
        propertyBinding: [{ space: "cdf_cdm", view, version: "v1", property, ...extra }] as never,
      });
    const key = (property: string, view = "CogniteAsset") =>
      bindingValueKey({ space: "cdf_cdm", view, version: "v1", property });
    const groups = [
      makeRuleGroup({ id: "g1", rules: [rule("risk")] }),
      makeRuleGroup({ id: "g2", rules: [rule("age")], tags: ["t"] }),
      makeRuleGroup({ id: "g4", rules: [rule("level", {}, "PumpReadings")], tags: ["t"] }),
    ];
    const relationGroup = makeRuleGroup({
      id: "g3",
      rules: [rule("rel", { relationType: "reverse_direct" })],
      tags: ["t"],
    });

    it("covers the asset groups whose scope includes the asset, by view-qualified key", () => {
      const bp = { ruleGroups: groups, ruleBundles: [] };
      expect(requiredAssetBindingProperties(bp, "s", undefined)).toEqual([key("risk")]);
      expect(requiredAssetBindingProperties(bp, "t", undefined)?.sort()).toEqual(
        [key("age"), key("level", "PumpReadings"), key("risk")].sort()
      );
      // A view the catalog knows as a time series view is never an asset's value.
      const kinds = new Map([["cdf_cdm:PumpReadings/v1", "timeseries" as const]]);
      expect(requiredAssetBindingProperties(bp, "t", kinds)?.sort()).toEqual(
        [key("age"), key("risk")].sort()
      );
    });

    it("is null when a relation binding is needed", () => {
      const bp = { ruleGroups: [...groups, relationGroup], ruleBundles: [] };
      expect(requiredAssetBindingProperties(bp, "t", undefined)).toBeNull();
      expect(requiredAssetBindingProperties(bp, "s", undefined)).toEqual([key("risk")]);
    });
  });

  describe("withLinkSeedBindings", () => {
    const seeds = new Map([["new", { requestedAt: 1000, bindings: { risk: 9 } }]]);

    it("adds the seeded values for a shape the data has none for", () => {
      const merged = withLinkSeedBindings(data, seeds, 500);
      expect(merged.propertyBindingsByShape?.new).toEqual({ risk: 9 });
      expect(data.propertyBindingsByShape).not.toHaveProperty("new");
    });

    it("replaces values left from an older link while the data is older than the link", () => {
      const stale: AttributeData = { ...data, propertyBindingsByShape: { new: { risk: 1 } } };
      expect(withLinkSeedBindings(stale, seeds, 500).propertyBindingsByShape?.new).toEqual({
        risk: 9,
      });
    });

    it("lets values fetched after the link win", () => {
      const fresh: AttributeData = { ...data, propertyBindingsByShape: { new: { risk: 3 } } };
      expect(withLinkSeedBindings(fresh, seeds, 1000)).toBe(fresh);
    });

    it("returns the data itself without seeds", () => {
      expect(withLinkSeedBindings(data, new Map(), 0)).toBe(data);
    });
  });

  describe("withLinkSeedRuleGroups", () => {
    const blueprint = { shapeRuleGroups: { a: ["g1"], new: ["g1"] } };

    it("adds the groups the blueprint does not hold yet", () => {
      const next = withLinkSeedRuleGroups(blueprint, new Map([["new", { ruleGroupIds: ["g2"] }]]));
      expect(next.shapeRuleGroups).toEqual({ a: ["g1"], new: ["g1", "g2"] });
      expect(blueprint.shapeRuleGroups.new).toEqual(["g1"]);
    });

    it("returns the blueprint itself once it holds them, or when there are none", () => {
      expect(withLinkSeedRuleGroups(blueprint, new Map([["new", { ruleGroupIds: ["g1"] }]]))).toBe(
        blueprint
      );
      expect(withLinkSeedRuleGroups(blueprint, new Map([["new", { ruleGroupIds: [] }]]))).toBe(
        blueprint
      );
      expect(withLinkSeedRuleGroups(blueprint, new Map([["new", {}]]))).toBe(blueprint);
    });
  });
});
