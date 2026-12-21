import type { BlueprintDefinition } from "@/Blueprint/typings";
import { buildRuleTargeting, ruleGroupsForShape } from "@/Blueprint/utils/rule-targeting";
import { makeRule, makeRuleGroup } from "@/test-utils/factories";
import { bindingValueKey } from "@/utils/cdf/data-sources/resolve-binding";
import { describe, expect, it } from "vitest";

import {
  type AttributeData,
  applyLinkOverrides,
  linkOverrideFromAttrs,
  requiredAssetBindingProperties,
  resolveEvalRuleGroupIdsForShape,
  retainRemovedShapeBindings,
  seedBindingsFromSameResource,
  unresolvedHydratedShapeKeys,
  withLinkSeedBindings,
  withUnevaluatedResultsCleared,
} from "./useRuleGroupEvaluation.lib";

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

describe("rule targeting of untagged groups", () => {
  it("gives every asset untagged asset groups and every time series untagged time series groups", () => {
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

describe("retainRemovedShapeBindings", () => {
  const values = { level: 5 };

  it("keeps values of removed shapes for the TTL and drops them after expiry or when still present", () => {
    const retainedSince = new Map<string, number>();
    const first = retainRemovedShapeBindings({
      prior: { deleted: values, live: values },
      fresh: { live: { level: 6 } },
      presentKeys: new Set(["live"]),
      retainedSince,
      now: 1_000,
      ttlMs: 100,
    });
    expect(first).toEqual({ live: { level: 6 }, deleted: values });

    const expired = retainRemovedShapeBindings({
      prior: { deleted: values },
      fresh: {},
      presentKeys: new Set(),
      retainedSince,
      now: 1_100,
      ttlMs: 100,
    });
    expect(expired).toEqual({});

    expect(
      retainRemovedShapeBindings({
        prior: { unlinked: values },
        fresh: {},
        presentKeys: new Set(["unlinked"]),
        retainedSince: new Map(),
        now: 0,
      })
    ).toEqual({});
  });
});

describe("unresolvedHydratedShapeKeys", () => {
  const data = {
    assets: [],
    timeseries: [],
    datapoints: [],
    propertyBindingsByShape: { known: { level: 1 } },
  };

  it("returns assigned or linked hydrated keys the last fetch has no values for, once", () => {
    const srg = { known: ["g1"], fresh: ["g1"], unassigned: [] };
    expect(
      unresolvedHydratedShapeKeys(["known", "fresh", "unassigned", "other"], srg, data, new Set())
    ).toEqual(["fresh"]);
    expect(unresolvedHydratedShapeKeys(["fresh"], srg, data, new Set(["fresh"]))).toEqual([]);
    const linked = new Set(["fresh-linked", "known"]);
    expect(
      unresolvedHydratedShapeKeys(["fresh-linked", "known", "plain"], {}, data, new Set(), linked)
    ).toEqual(["fresh-linked"]);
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

  it("resolves asset, timeseries, and explicit unlinked groups", () => {
    expect(resolveEvalRuleGroupIdsForShape("drawn-1", context)).toEqual([
      "rg-sheet",
      "rg-pump",
      "rg-bulk",
    ]);
    expect(
      resolveEvalRuleGroupIdsForShape("chip-1", {
        ...context,
        effectiveShapeRuleGroups: { "chip-1": ["rg-sheet"] },
      })
    ).toEqual(["rg-ts", "rg-ts-all"]);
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

  it("reads link from attrs and applies/drops overrides over stale blueprint", () => {
    expect(linkOverrideFromAttrs({})).toBeNull();
    expect(linkOverrideFromAttrs({ coreAssetExternalId: "A", coreAssetSpace: "sp" })).toEqual({
      resourceType: "asset",
      externalId: "A",
      space: "sp",
    });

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
    propertyBindingsByShape: { donor: { risk: 9 }, empty: {} },
  };
  const linkedRefs = new Map<string, Ref>([
    ["empty", asset("a1")],
    ["donor", asset("a1", "resolved-space")],
  ]);
  const link = (externalId: string) => ({ resourceType: "asset" as const, externalId });

  it("seedBindingsFromSameResource copies values from donor when required properties match", () => {
    const seed = seedBindingsFromSameResource({
      shapeKey: "new",
      link: link("a1"),
      data,
      linkedRefs,
      requiredProperties: ["risk"],
    });
    expect(seed).toEqual({ bindings: { risk: 9 }, linkedRef: asset("a1", "resolved-space") });
    expect(
      seedBindingsFromSameResource({
        shapeKey: "new",
        link: link("a1"),
        data,
        linkedRefs,
        requiredProperties: ["risk", "age"],
      })
    ).toBeUndefined();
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

  it("requiredAssetBindingProperties returns view-qualified keys or null for relation bindings", () => {
    const rule = (property: string, extra: object = {}) =>
      makeRule({
        id: property,
        propertyBinding: [
          { space: "cdf_cdm", view: "CogniteAsset", version: "v1", property, ...extra },
        ] as never,
      });
    const key = (property: string) =>
      bindingValueKey({ space: "cdf_cdm", view: "CogniteAsset", version: "v1", property });
    const bp = {
      ruleGroups: [
        makeRuleGroup({ id: "g1", rules: [rule("risk")] }),
        makeRuleGroup({
          id: "g2",
          rules: [rule("rel", { relationType: "reverse_direct" })],
          tags: ["t"],
        }),
      ],
      ruleBundles: [],
    };
    expect(requiredAssetBindingProperties(bp, "s", undefined)).toEqual([key("risk")]);
    expect(requiredAssetBindingProperties(bp, "t", undefined)).toBeNull();
  });

  it("withLinkSeedBindings seeds missing/stale values and lets newer fetches win", () => {
    const seeds = new Map([["new", { requestedAt: 1000, bindings: { risk: 9 } }]]);
    expect(withLinkSeedBindings(data, seeds, 500).propertyBindingsByShape?.new).toEqual({
      risk: 9,
    });
    const fresh: AttributeData = { ...data, propertyBindingsByShape: { new: { risk: 3 } } };
    expect(withLinkSeedBindings(fresh, seeds, 1000)).toBe(fresh);
  });
});
