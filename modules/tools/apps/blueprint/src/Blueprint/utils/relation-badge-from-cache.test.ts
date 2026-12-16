import type { BlueprintDefinition } from "@/Blueprint/typings";
import { deriveShapeRuleGroups } from "@/Blueprint/utils/rule-targeting";
import { makeRule, makeRuleGroup } from "@/test-utils";
import Konva from "konva";
import { beforeEach, describe, expect, it } from "vitest";
import {
  buildFiredRelationAlertOutputsFromCache,
  buildRelationBadgeOutputsFromCache,
  clearRelationOverlayLookupCaches,
  collectAssetDrawingShapeKeysFromStage,
  collectDiagramAnnotationDrawingShapeKeysFromStage,
  computeRelationFillForNode,
  computeRelationOverlayForNode,
  enrichShapeLinkedRefFromKonvaStage,
  findDrawingNodeForShapeKey,
  isAwaitingRelationCacheForShape,
  isDiagramAnnotationDrawingNode,
  isFileUrlContainerShapeKey,
  linkedDiagramAnnotationShapeKeysFromBlueprintExport,
  linkedShapeKeysForRelationOverlay,
  linkedShapeKeysFromBlueprintExport,
  lookupRelationCacheEntryForCandidates,
  resolveAssetRefForShapeKeyFromBlueprint,
  resolveAssetRefFromKonvaNode,
  resolveExplicitRuleGroupIdsForShape,
  resolveRelationAssignedGroupIdsForShape,
  resolveRelationEvalResult,
  shapeKeysWithRelationCacheEntry,
  timeseriesShapeKeysFromBlueprint,
} from "./relation-badge-from-cache";

describe("buildRelationBadgeOutputsFromCache", () => {
  it("returns empty array when blueprint or asset ref is missing", () => {
    expect(
      buildRelationBadgeOutputsFromCache("shape-a", undefined, new Map(), new Map(), {
        space: "s",
        externalId: "a",
      })
    ).toEqual([]);
    expect(
      buildRelationBadgeOutputsFromCache(
        "shape-a",
        { ruleGroups: [], shapeRuleGroups: {} } as unknown as BlueprintDefinition,
        new Map(),
        new Map(),
        null
      )
    ).toEqual([]);
  });

  it("emits one neutral overlay output per rule group when multiple rules share a relation binding", () => {
    const groupId = "group-1";
    const blueprint = {
      ruleGroups: [
        {
          id: groupId,
          name: "Rule 1",
          rules: [
            {
              id: "unhealthy",
              type: "expression",
              expression: "activities_count > 2",
              output: { fill: "#fca5a5" },
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "activities",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "Activity", version: "v1" },
                  relationLinkProperty: "asset",
                },
              ],
            },
            {
              id: "healthy",
              type: "expression",
              expression: "activities_count <= 2",
              output: { fill: "#86efac" },
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "activities",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "Activity", version: "v1" },
                  relationLinkProperty: "asset",
                },
              ],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-a": [groupId] },
      ornateShapes: [
        {
          attrs: { id: "shape-a", coreAssetExternalId: "asset-1", coreAssetSpace: "cdf_cdm" },
        },
      ],
    } as unknown as BlueprintDefinition;

    const cache = new Map([
      [
        "shape-a:Activity",
        {
          instances: [
            { space: "a", externalId: "1", version: 1 },
            { space: "a", externalId: "2", version: 1 },
          ],
        },
      ],
    ]);

    const outputs = buildRelationBadgeOutputsFromCache(
      "shape-a",
      blueprint,
      cache,
      new Map(),
      { space: "cdf_cdm", externalId: "asset-1" },
      { linkedShapeKeySet: new Set(["shape-a"]), tsShapeKeySet: new Set() }
    );

    expect(outputs).toHaveLength(1);
    expect(outputs[0]?.id).toBe(groupId);
    expect(outputs[0]?.fill).toBeUndefined();
    expect(outputs[0]?.relationCount).toBe(2);
    expect(outputs[0]?.metadata?.relationBadgeOverlay).toBe("true");
  });

  it("two rules same binding different filters — count uses fired rule's filter", () => {
    const groupId = "group-wo";
    const blueprint = {
      ruleGroups: [
        {
          id: groupId,
          name: "Work Orders",
          rules: [
            {
              id: "overdue",
              type: "expression",
              expression: "workOrders_count > 2",
              output: { fill: "#fca5a5" },
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "workOrders",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
                  relationLinkProperty: "asset",
                  relationFilterCondition: "status == 'overdue'",
                },
              ],
            },
            {
              id: "resolved",
              type: "expression",
              expression: "workOrders_count <= 2",
              output: { fill: "#86efac" },
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "workOrders",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
                  relationLinkProperty: "asset",
                },
              ],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-a": [groupId] },
      ornateShapes: [
        {
          attrs: { id: "shape-a", coreAssetExternalId: "asset-1", coreAssetSpace: "cdf_cdm" },
        },
      ],
    } as unknown as BlueprintDefinition;

    const cache = new Map([
      [
        "shape-a:WorkOrder",
        {
          instances: [
            { space: "a", externalId: "1", version: 1, properties: { status: "overdue" } },
            { space: "a", externalId: "2", version: 1, properties: { status: "overdue" } },
            { space: "a", externalId: "3", version: 1, properties: { status: "overdue" } },
            { space: "a", externalId: "4", version: 1, properties: { status: "open" } },
            { space: "a", externalId: "5", version: 1, properties: { status: "open" } },
          ],
        },
      ],
    ]);

    const outputs = buildRelationBadgeOutputsFromCache(
      "shape-a",
      blueprint,
      cache,
      new Map(),
      { space: "cdf_cdm", externalId: "asset-1" },
      { linkedShapeKeySet: new Set(["shape-a"]), tsShapeKeySet: new Set() }
    );

    expect(outputs).toHaveLength(1);
    expect(outputs[0]?.relationCount).toBe(3);
  });

  it("no filter falls back to total instances.length", () => {
    const groupId = "group-wo";
    const blueprint = {
      ruleGroups: [
        {
          id: groupId,
          name: "Work Orders",
          rules: [
            {
              id: "r1",
              type: "expression",
              expression: "workOrders_count > 0",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "workOrders",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
                  relationLinkProperty: "asset",
                },
              ],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-a": [groupId] },
      ornateShapes: [
        {
          attrs: { id: "shape-a", coreAssetExternalId: "asset-1", coreAssetSpace: "cdf_cdm" },
        },
      ],
    } as unknown as BlueprintDefinition;

    const cache = new Map([
      [
        "shape-a:WorkOrder",
        {
          instances: [
            { space: "a", externalId: "1", version: 1 },
            { space: "a", externalId: "2", version: 1 },
            { space: "a", externalId: "3", version: 1 },
            { space: "a", externalId: "4", version: 1 },
            { space: "a", externalId: "5", version: 1 },
          ],
        },
      ],
    ]);

    const outputs = buildRelationBadgeOutputsFromCache(
      "shape-a",
      blueprint,
      cache,
      new Map(),
      { space: "cdf_cdm", externalId: "asset-1" },
      { linkedShapeKeySet: new Set(["shape-a"]), tsShapeKeySet: new Set() }
    );

    expect(outputs).toHaveLength(1);
    expect(outputs[0]?.relationCount).toBe(5);
  });

  it("seenBindings not marked before rule fires — second group wins if first group has no firing rule", () => {
    const groupA = "group-a";
    const groupB = "group-b";
    const blueprint = {
      ruleGroups: [
        {
          id: groupA,
          name: "No fire",
          rules: [
            {
              id: "r1",
              type: "expression",
              expression: "workOrders_count > 10",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "workOrders",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
                  relationLinkProperty: "asset",
                },
              ],
            },
          ],
        },
        {
          id: groupB,
          name: "Fires",
          rules: [
            {
              id: "r2",
              type: "expression",
              expression: "workOrders_count > 0",
              output: { fill: "#0f0" },
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "workOrders",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
                  relationLinkProperty: "asset",
                  relationFilterCondition: "status == 'overdue'",
                },
              ],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-a": [groupA, groupB] },
      ornateShapes: [
        {
          attrs: { id: "shape-a", coreAssetExternalId: "asset-1", coreAssetSpace: "cdf_cdm" },
        },
      ],
    } as unknown as BlueprintDefinition;

    const cache = new Map([
      [
        "shape-a:WorkOrder",
        {
          instances: [
            { space: "a", externalId: "1", version: 1, properties: { status: "overdue" } },
            { space: "a", externalId: "2", version: 1, properties: { status: "overdue" } },
            { space: "a", externalId: "3", version: 1, properties: { status: "open" } },
          ],
        },
      ],
    ]);

    const outputs = buildRelationBadgeOutputsFromCache(
      "shape-a",
      blueprint,
      cache,
      new Map(),
      { space: "cdf_cdm", externalId: "asset-1" },
      { linkedShapeKeySet: new Set(["shape-a"]), tsShapeKeySet: new Set() }
    );

    expect(outputs).toHaveLength(1);
    expect(outputs[0]?.id).toBe(groupB);
    expect(outputs[0]?.relationCount).toBe(2);
  });

  it("_any rule with filter — count uses filtered instances not total", () => {
    const groupId = "group-wo";
    const blueprint = {
      ruleGroups: [
        {
          id: groupId,
          name: "Exception WOs",
          rules: [
            {
              id: "r1",
              type: "expression",
              expression: "workOrders_any == true",
              output: { fill: "#fca5a5" },
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "workOrders",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
                  relationLinkProperty: "asset",
                  relationFilterCondition: "status == 'overdue'",
                },
              ],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-a": [groupId] },
      ornateShapes: [
        {
          attrs: { id: "shape-a", coreAssetExternalId: "asset-1", coreAssetSpace: "cdf_cdm" },
        },
      ],
    } as unknown as BlueprintDefinition;

    const cache = new Map([
      [
        "shape-a:WorkOrder",
        {
          instances: [
            { space: "a", externalId: "1", version: 1, properties: { status: "overdue" } },
            { space: "a", externalId: "2", version: 1, properties: { status: "overdue" } },
            { space: "a", externalId: "3", version: 1, properties: { status: "overdue" } },
            { space: "a", externalId: "4", version: 1, properties: { status: "open" } },
            { space: "a", externalId: "5", version: 1, properties: { status: "open" } },
          ],
        },
      ],
    ]);

    const outputs = buildRelationBadgeOutputsFromCache(
      "shape-a",
      blueprint,
      cache,
      new Map(),
      { space: "cdf_cdm", externalId: "asset-1" },
      { linkedShapeKeySet: new Set(["shape-a"]), tsShapeKeySet: new Set() }
    );

    expect(outputs).toHaveLength(1);
    expect(outputs[0]?.relationCount).toBe(3);
  });

  it("disabled group emits no badge (Phase B)", () => {
    const groupId = "group-wo";
    const blueprint = {
      ruleGroups: [
        {
          id: groupId,
          name: "Work Orders",
          enabled: false,
          rules: [
            {
              id: "r1",
              type: "expression",
              expression: "workOrders_count > 0",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "workOrders",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
                  relationLinkProperty: "asset",
                },
              ],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-a": [groupId] },
      ornateShapes: [
        {
          attrs: { id: "shape-a", coreAssetExternalId: "asset-1", coreAssetSpace: "cdf_cdm" },
        },
      ],
    } as unknown as BlueprintDefinition;

    const cache = new Map([
      [
        "shape-a:WorkOrder",
        {
          instances: [
            { space: "a", externalId: "1", version: 1 },
            { space: "a", externalId: "2", version: 1 },
          ],
        },
      ],
    ]);

    const outputs = buildRelationBadgeOutputsFromCache(
      "shape-a",
      blueprint,
      cache,
      new Map(),
      { space: "cdf_cdm", externalId: "asset-1" },
      { linkedShapeKeySet: new Set(["shape-a"]), tsShapeKeySet: new Set() }
    );

    expect(outputs).toEqual([]);
  });

  it("bundle-suppressed group emits no badge (Phase B)", () => {
    const groupId = "group-wo";
    const bundleId = "bundle-1";
    const blueprint = {
      ruleGroups: [
        {
          id: groupId,
          name: "Work Orders",
          enabled: true,
          rules: [
            {
              id: "r1",
              type: "expression",
              expression: "workOrders_count > 0",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "workOrders",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
                  relationLinkProperty: "asset",
                },
              ],
            },
          ],
        },
      ],
      ruleBundles: [
        {
          id: bundleId,
          name: "WO Bundle",
          enabled: false,
          ruleGroupIds: [groupId],
        },
      ],
      shapeRuleGroups: { "shape-a": [groupId] },
      ornateShapes: [
        {
          attrs: { id: "shape-a", coreAssetExternalId: "asset-1", coreAssetSpace: "cdf_cdm" },
        },
      ],
    } as unknown as BlueprintDefinition;

    const cache = new Map([
      [
        "shape-a:WorkOrder",
        {
          instances: [
            { space: "a", externalId: "1", version: 1 },
            { space: "a", externalId: "2", version: 1 },
          ],
        },
      ],
    ]);

    const outputs = buildRelationBadgeOutputsFromCache(
      "shape-a",
      blueprint,
      cache,
      new Map(),
      { space: "cdf_cdm", externalId: "asset-1" },
      { linkedShapeKeySet: new Set(["shape-a"]), tsShapeKeySet: new Set() }
    );

    expect(outputs).toEqual([]);
  });

  it("buildFiredRelationAlertOutputsFromCache only emits when expression fires and group is enabled", () => {
    const groupId = "group-wo";
    const blueprint = {
      ruleGroups: [
        {
          id: groupId,
          name: "Overdue WOs",
          enabled: true,
          rules: [
            {
              id: "r1",
              expression: "workOrders_count > 0",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "workOrders",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
                  relationLinkProperty: "asset",
                },
              ],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-a": [groupId] },
      ornateShapes: [
        {
          attrs: { id: "shape-a", coreAssetExternalId: "asset-1", coreAssetSpace: "cdf_cdm" },
        },
      ],
    } as unknown as BlueprintDefinition;

    const cache = new Map([
      [
        "shape-a:WorkOrder",
        {
          instances: [{ space: "a", externalId: "wo-1", version: 1, properties: {} }],
        },
      ],
    ]);

    const fired = buildFiredRelationAlertOutputsFromCache(
      "shape-a",
      blueprint,
      cache,
      new Map(),
      { space: "cdf_cdm", externalId: "asset-1" },
      { linkedShapeKeySet: new Set(["shape-a"]), konvaAssetLinked: true }
    );

    expect(fired).toHaveLength(1);
    expect(fired[0]).toMatchObject({
      id: groupId,
      expression: "workOrders_count > 0",
      relationCount: 1,
      fill: "#f00",
    });

    const disabledBlueprint = {
      ...blueprint,
      ruleGroups: [{ ...blueprint.ruleGroups![0], enabled: false }],
    } as BlueprintDefinition;
    expect(
      buildFiredRelationAlertOutputsFromCache(
        "shape-a",
        disabledBlueprint,
        cache,
        new Map(),
        { space: "cdf_cdm", externalId: "asset-1" },
        { linkedShapeKeySet: new Set(["shape-a"]), konvaAssetLinked: true }
      )
    ).toEqual([]);
  });

  it("buildFiredRelationAlertOutputsFromCache _any rule with filter — relationCount is filtered not total", () => {
    const groupId = "group-wo";
    const blueprint = {
      ruleGroups: [
        {
          id: groupId,
          name: "Exception WOs",
          enabled: true,
          rules: [
            {
              id: "r1",
              expression: "workOrders_any == true",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "workOrders",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
                  relationLinkProperty: "asset",
                  relationFilterCondition: "status == 'overdue'",
                },
              ],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-a": [groupId] },
      ornateShapes: [
        {
          attrs: { id: "shape-a", coreAssetExternalId: "asset-1", coreAssetSpace: "cdf_cdm" },
        },
      ],
    } as unknown as BlueprintDefinition;

    const cache = new Map([
      [
        "shape-a:WorkOrder",
        {
          instances: [
            { space: "a", externalId: "1", version: 1, properties: { status: "overdue" } },
            { space: "a", externalId: "2", version: 1, properties: { status: "overdue" } },
            { space: "a", externalId: "3", version: 1, properties: { status: "open" } },
            { space: "a", externalId: "4", version: 1, properties: { status: "open" } },
            { space: "a", externalId: "5", version: 1, properties: { status: "open" } },
          ],
        },
      ],
    ]);

    const fired = buildFiredRelationAlertOutputsFromCache(
      "shape-a",
      blueprint,
      cache,
      new Map(),
      { space: "cdf_cdm", externalId: "asset-1" },
      { linkedShapeKeySet: new Set(["shape-a"]), konvaAssetLinked: true }
    );

    expect(fired).toHaveLength(1);
    expect(fired[0]).toMatchObject({
      id: groupId,
      expression: "workOrders_any == true",
      relationCount: 2,
      fill: "#f00",
    });
  });

  it("resolveRelationEvalResult finds data via dedupe when per-shape cache key misses", () => {
    const dedupeKey = "cdf_cdm/asset-1|rs/Activity/v1|asset";
    const blueprint = {
      ornateShapes: [
        {
          attrs: {
            id: "legacy-asset-1-shape-abc",
            coreAssetExternalId: "asset-1",
            coreAssetSpace: "cdf_cdm",
          },
        },
      ],
    } as unknown as BlueprintDefinition;
    const byDedupe = new Map([
      [dedupeKey, { instances: [{ space: "a", externalId: "1", version: 1 }] }],
    ]);
    const binding = {
      relationType: "reverse_direct" as const,
      relationView: { space: "rs", externalId: "Activity", version: "v1" },
      relationLinkProperty: "asset",
      property: "activities",
      space: "",
      view: "",
      version: "v1",
      extractor: "CURRENT_VALUE" as const,
    };
    const result = resolveRelationEvalResult(
      "legacy-asset-1-shape-abc",
      binding,
      blueprint,
      new Map(),
      byDedupe,
      new Map()
    );
    expect(result?.instances).toHaveLength(1);
  });
});

describe("computeRelationFillForNode", () => {
  it("returns undefined when group.enabled is false", () => {
    const groupId = "group-wo";
    const blueprint = {
      ruleGroups: [
        {
          id: groupId,
          name: "Work Orders",
          enabled: false,
          rules: [
            {
              id: "overdue",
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
        },
      ],
      shapeRuleGroups: { "shape-a": [groupId] },
    } as unknown as BlueprintDefinition;

    const cache = new Map([
      [
        "shape-a:WorkOrder",
        {
          instances: [
            { space: "a", externalId: "wo-1", version: 1 },
            { space: "a", externalId: "wo-2", version: 1 },
          ],
        },
      ],
    ]);

    const fill = computeRelationFillForNode(
      "shape-a",
      { space: "cdf_cdm", externalId: "asset-1" },
      blueprint,
      cache,
      new Map(),
      { linkedShapeKeySet: new Set(["shape-a"]), tsShapeKeySet: new Set() }
    );

    expect(fill).toBeUndefined();
  });

  it("returns fill color when relation rule fires", () => {
    const groupId = "group-wo-on";
    const blueprint = {
      ruleGroups: [
        {
          id: groupId,
          name: "Work Orders",
          enabled: true,
          rules: [
            {
              id: "overdue",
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
        },
      ],
      shapeRuleGroups: { "shape-a": [groupId] },
    } as unknown as BlueprintDefinition;

    const cache = new Map([
      [
        "shape-a:WorkOrder",
        {
          instances: [{ space: "a", externalId: "wo-1", version: 1 }],
        },
      ],
    ]);

    expect(
      computeRelationFillForNode(
        "shape-a",
        { space: "cdf_cdm", externalId: "asset-1" },
        blueprint,
        cache,
        new Map(),
        { linkedShapeKeySet: new Set(["shape-a"]) }
      )
    ).toBe("#ff0000");
  });
});

describe("isDiagramAnnotationDrawingNode", () => {
  it("returns true for FILE_URL diagram annotation rects only", () => {
    const annotation = { attrs: { parentFileId: "file-1", coreAssetExternalId: "a1" } };
    const assetBox = { attrs: { coreAssetExternalId: "a1" } };
    const tsAnnotation = {
      attrs: {
        parentFileId: "file-1",
        parentAssetShapeId: "ts-1",
        coreTimeseriesExternalId: "ts-1",
      },
    };
    expect(isDiagramAnnotationDrawingNode(annotation as never)).toBe(true);
    expect(isDiagramAnnotationDrawingNode(assetBox as never)).toBe(false);
    expect(isDiagramAnnotationDrawingNode(tsAnnotation as never)).toBe(false);
  });
});

describe("resolveExplicitRuleGroupIdsForShape", () => {
  beforeEach(() => {
    clearRelationOverlayLookupCaches();
  });

  it("resolves shapeRuleGroups keyed by Konva node id when eval uses attrs.id", () => {
    const groupId = "asset-group";
    const blueprint = {
      ruleGroups: [{ id: groupId, name: "Asset rule" }],
      shapeRuleGroups: { "konva-rect-99": [groupId] },
      ornateShapes: [
        {
          attrs: {
            id: "export-rect-1",
            parentFileId: "file-1",
            coreAssetExternalId: "asset-1",
          },
        },
      ],
    } as unknown as BlueprintDefinition;

    const stage = {
      find: () => [
        {
          attrs: { id: "export-rect-1", parentFileId: "file-1" },
          id: () => "konva-rect-99",
          getAttr: (name: string) => (name === "parentFileId" ? "file-1" : undefined),
        },
      ],
    } as unknown as Parameters<typeof resolveExplicitRuleGroupIdsForShape>[3];

    expect(
      resolveExplicitRuleGroupIdsForShape(
        blueprint,
        "export-rect-1",
        blueprint.shapeRuleGroups,
        stage
      )
    ).toEqual([groupId]);
  });

  it("returns direct shapeRuleGroups hit without needing stage lookup", () => {
    const groupId = "direct-group";
    const blueprint = {
      ruleGroups: [{ id: groupId, name: "Direct Group" }],
      shapeRuleGroups: { "shape-key-1": [groupId] },
      ornateShapes: [],
    } as unknown as BlueprintDefinition;

    expect(
      resolveExplicitRuleGroupIdsForShape(blueprint, "shape-key-1", blueprint.shapeRuleGroups)
    ).toEqual([groupId]);
  });

  it("uses a TS-linked shape's derived entry as it is: a foreign tag never reaches it", () => {
    const tsExt = "SITE_A.L4.CO.FNCLL601";
    const tagged1301 = "rg-1301";
    const tagged1802 = "rg-1802";
    const tagged556 = "rg-556";
    const tsShapeId = "ts-shape-1";
    const tsRule = makeRule({
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteTimeSeries",
          version: "v1",
          property: "value",
          extractor: "CURRENT_VALUE",
        },
      ],
    });
    const stored = {
      ruleGroups: [
        makeRuleGroup({ id: tagged1301, name: "Rule 1301", tags: [tsExt], rules: [tsRule] }),
        makeRuleGroup({ id: tagged1802, name: "Rule 1802", tags: [tsExt], rules: [tsRule] }),
        makeRuleGroup({
          id: tagged556,
          name: "Rule 556",
          tags: ["SITE_A.L4.CO.FNNHD230"],
          rules: [tsRule],
        }),
      ],
      ruleBundles: [],
      ornateShapes: [{ attrs: { id: tsShapeId, coreTimeseriesExternalId: tsExt } }],
      // A stale entry from before tags were the scope.
      shapeRuleGroups: { [tsShapeId]: [tagged1301, tagged1802, tagged556] },
    } as unknown as BlueprintDefinition;
    // The entry as scope maintenance keeps it.
    const blueprint = {
      ...stored,
      shapeRuleGroups: deriveShapeRuleGroups(stored, undefined),
    } as BlueprintDefinition;

    const result = resolveExplicitRuleGroupIdsForShape(
      blueprint,
      tsShapeId,
      blueprint.shapeRuleGroups
    );
    expect(result).toEqual([tagged1301, tagged1802]);
    expect(result).not.toContain(tagged556);
  });

  it("inherits from FILE_URL parent via ornateShapes when no direct shapeRuleGroups entry and no stage", () => {
    const groupId = "inherited-group";
    const fileId = "file-url-shape";
    const rectId = "annotation-rect-1";
    const blueprint = {
      ruleGroups: [{ id: groupId, name: "Inherited Group" }],
      ornateShapes: [
        { attrs: { id: fileId, type: "FILE_URL" } },
        { attrs: { id: rectId, parentFileId: fileId, coreAssetExternalId: "asset-x" } },
      ],
      shapeRuleGroups: { [fileId]: [groupId] },
    } as unknown as BlueprintDefinition;

    const result = resolveExplicitRuleGroupIdsForShape(
      blueprint,
      rectId,
      blueprint.shapeRuleGroups
    );
    expect(result).toEqual([groupId]);
  });

  it("returns only tag-matched groups for TS-linked shapes with parentFileId (not bulk inheritance)", () => {
    const tsExt = "SITE_A.L4.CO.FNCLL601";
    const tagged1301 = "rg-1301";
    const tagged1802 = "rg-1802";
    const tagged556 = "rg-556";
    const bulkInherited = "rg-bulk-no-tag";
    const fileId = "file-pid";
    const tsShapeId = "ts-overlay-1";
    const blueprint = {
      ruleGroups: [
        { id: tagged1301, name: "Rule 1301", tags: [tsExt] },
        { id: tagged1802, name: "Rule 1802", tags: [tsExt] },
        { id: tagged556, name: "Rule 556", tags: ["SITE_A.L4.CO.FNNHD230"] },
        { id: bulkInherited, name: "Bulk group", tags: [] },
      ],
      ruleBundles: [{ id: "bundle-1", bulkApply: true, ruleGroupIds: [bulkInherited, tagged556] }],
      ornateShapes: [
        { attrs: { id: fileId, type: "FILE_URL" } },
        {
          attrs: {
            id: tsShapeId,
            parentFileId: fileId,
            coreTimeseriesExternalId: tsExt,
          },
        },
      ],
      shapeRuleGroups: { [fileId]: [bulkInherited, tagged556] },
    } as unknown as BlueprintDefinition;

    const result = resolveExplicitRuleGroupIdsForShape(blueprint, tsShapeId, {});
    expect(result).toEqual([tagged1301, tagged1802]);
    expect(result).not.toContain(tagged556);
    expect(result).not.toContain(bulkInherited);
  });

  it("returns tag-matched groups for TS-linked Konva node with parentFileId (not bulk inheritance)", () => {
    const tsExt = "SITE_A.L4.CO.FNCLL601";
    const tagged1301 = "rg-1301";
    const bulkInherited = "rg-bulk";
    const fileId = "file-pid";
    const tsShapeId = "ts-live";
    const blueprint = {
      ruleGroups: [
        { id: tagged1301, name: "Rule 1301", tags: [tsExt] },
        { id: bulkInherited, name: "Bulk", tags: [] },
      ],
      ruleBundles: [{ id: "bundle-1", bulkApply: true, ruleGroupIds: [bulkInherited] }],
      ornateShapes: [],
      shapeRuleGroups: { [fileId]: [bulkInherited] },
    } as unknown as BlueprintDefinition;

    const stage = {
      find: () => [
        {
          attrs: {
            id: tsShapeId,
            parentFileId: fileId,
            coreTimeseriesExternalId: tsExt,
          },
          id: () => tsShapeId,
          getAttr: (name: string) => {
            if (name === "parentFileId") return fileId;
            if (name === "coreTimeseriesExternalId") return tsExt;
            return undefined;
          },
        },
      ],
    } as unknown as Parameters<typeof resolveExplicitRuleGroupIdsForShape>[3];

    expect(resolveExplicitRuleGroupIdsForShape(blueprint, tsShapeId, {}, stage)).toEqual([
      tagged1301,
    ]);
  });

  it("returns [] when shapeKey is not in shapeRuleGroups and has no parentFileId in ornateShapes", () => {
    const blueprint = {
      ruleGroups: [{ id: "some-group", name: "Some Group" }],
      ornateShapes: [{ attrs: { id: "shape-no-parent" } }],
      shapeRuleGroups: {},
    } as unknown as BlueprintDefinition;

    expect(
      resolveExplicitRuleGroupIdsForShape(blueprint, "shape-no-parent", blueprint.shapeRuleGroups)
    ).toEqual([]);
  });

  it("caches results across repeated lookups for the same shapeKey", () => {
    const groupId = "cached-group";
    const blueprint = {
      externalId: "bp-1",
      ruleGroups: [{ id: groupId, name: "Cached Group" }],
      shapeRuleGroups: { "shape-a": [groupId] },
      ornateShapes: [],
    } as unknown as BlueprintDefinition;

    expect(
      resolveExplicitRuleGroupIdsForShape(blueprint, "shape-a", blueprint.shapeRuleGroups)
    ).toEqual([groupId]);
    const mutated = {
      ...blueprint,
      shapeRuleGroups: { "shape-a": ["other-group"] },
    } as unknown as BlueprintDefinition;
    expect(
      resolveExplicitRuleGroupIdsForShape(mutated, "shape-a", mutated.shapeRuleGroups)
    ).toEqual(["other-group"]);
  });
});

describe("isAwaitingRelationCacheForShape", () => {
  it("is true when linked but no cache entry exists", () => {
    expect(
      isAwaitingRelationCacheForShape(
        "shape-1",
        ["shape-1"],
        new Set<string>(),
        [],
        new Set(["shape-1"])
      )
    ).toBe(true);
  });

  it("is false when cache entry exists for a candidate key", () => {
    expect(
      isAwaitingRelationCacheForShape(
        "shape-1",
        ["shape-1", "konva-id"],
        new Set(["konva-id"]),
        ["group-1"],
        new Set(["shape-1"])
      )
    ).toBe(false);
  });

  it("is true when explicit rule groups exist but no cache entry", () => {
    expect(
      isAwaitingRelationCacheForShape(
        "shape-1",
        ["shape-1"],
        new Set<string>(),
        ["group-1"],
        new Set()
      )
    ).toBe(true);
  });

  it("is false when no cache, no explicit groups, and shape not linked", () => {
    expect(
      isAwaitingRelationCacheForShape(
        "shape-1",
        ["shape-1"],
        new Set<string>(),
        [],
        new Set(["other"])
      )
    ).toBe(false);
  });
});

describe("shapeKeysWithRelationCacheEntry", () => {
  it("extracts shape key prefix before colon", () => {
    const keys = shapeKeysWithRelationCacheEntry(
      new Map([
        ["shape-a:Activity", { instances: [] }],
        ["shape-b:WorkOrder", { instances: [] }],
        ["invalid", { instances: [] }],
      ])
    );
    expect(keys).toEqual(new Set(["shape-a", "shape-b"]));
  });
});

describe("isFileUrlContainerShapeKey", () => {
  it("detects FILE_URL container shapes by ornate export", () => {
    const blueprint = {
      ornateShapes: [
        { attrs: { id: "file-1", type: "FILE_URL" } },
        { attrs: { id: "rect-1", coreAssetExternalId: "a-1" } },
      ],
    } as unknown as BlueprintDefinition;
    expect(isFileUrlContainerShapeKey(blueprint, "file-1")).toBe(true);
    expect(isFileUrlContainerShapeKey(blueprint, "rect-1")).toBe(false);
    expect(isFileUrlContainerShapeKey(undefined, "file-1")).toBe(false);
    expect(isFileUrlContainerShapeKey(blueprint, "")).toBe(false);
  });
});

describe("linked shape key collectors", () => {
  const blueprint = {
    ornateShapes: [
      {
        attrs: {
          id: "annot-1",
          parentFileId: "file-1",
          coreAssetExternalId: "asset-1",
        },
      },
      {
        attrs: {
          id: "ts-annot",
          parentFileId: "file-1",
          parentAssetShapeId: "ts-shape",
          coreTimeseriesExternalId: "ts-1",
        },
      },
      {
        attrs: {
          id: "asset-box",
          coreAssetExternalId: "asset-2",
          coreFileExternalId: "file-ref",
        },
      },
      { attrs: { id: "ts-shape", coreTimeseriesExternalId: "ts-2" } },
    ],
  } as unknown as BlueprintDefinition;

  it("linkedDiagramAnnotationShapeKeysFromBlueprintExport filters diagram annotations", () => {
    expect(linkedDiagramAnnotationShapeKeysFromBlueprintExport(blueprint)).toEqual(
      new Set(["annot-1"])
    );
  });

  it("linkedShapeKeysFromBlueprintExport collects linked resource shapes", () => {
    expect(linkedShapeKeysFromBlueprintExport(blueprint)).toEqual(
      new Set(["annot-1", "ts-annot", "asset-box", "ts-shape"])
    );
  });

  it("timeseriesShapeKeysFromBlueprint collects TS-linked shapes", () => {
    expect(timeseriesShapeKeysFromBlueprint(blueprint)).toEqual(new Set(["ts-annot", "ts-shape"]));
  });
});

describe("lookupRelationCacheEntryForCandidates", () => {
  it("falls back to dedupe key when per-shape cache misses", () => {
    const binding = {
      relationView: { space: "rs", externalId: "Activity", version: "v1" },
      relationLinkProperty: "asset",
      property: "activities",
      space: "",
      view: "",
      version: "v1",
      extractor: "CURRENT_VALUE" as const,
    };
    const assetRef = { space: "cdf_cdm", externalId: "asset-1" };
    const dedupeKey = "cdf_cdm/asset-1|rs/Activity/v1|asset";
    const hit = lookupRelationCacheEntryForCandidates(
      ["shape-a", "shape-b"],
      binding,
      assetRef,
      new Map(),
      new Map([[dedupeKey, { instances: [{ space: "a", externalId: "1", version: 1 }] }]])
    );
    expect(hit?.instances).toHaveLength(1);
  });
});

describe("resolveRelationAssignedGroupIdsForShape", () => {
  it("applies bulk bundle ids for linked non-TS shapes", () => {
    const blueprint = {
      ruleGroups: [{ id: "rg-bulk", name: "Bulk", enabled: true, rules: [] }],
      ruleBundles: [
        { id: "b1", name: "Bundle", enabled: true, bulkApply: true, ruleGroupIds: ["rg-bulk"] },
      ],
      shapeRuleGroups: { "shape-a": ["rg-explicit"] },
    } as unknown as BlueprintDefinition;

    expect(
      resolveRelationAssignedGroupIdsForShape("shape-a", blueprint, {
        linkedShapeKeySet: new Set(["shape-a"]),
        tsShapeKeySet: new Set(),
      })
    ).toEqual(["rg-explicit", "rg-bulk"]);
  });

  it("skips bulk apply for timeseries shapes", () => {
    const blueprint = {
      ruleGroups: [{ id: "rg-bulk", name: "Bulk", enabled: true, rules: [] }],
      ruleBundles: [
        { id: "b1", name: "Bundle", enabled: true, bulkApply: true, ruleGroupIds: ["rg-bulk"] },
      ],
      shapeRuleGroups: { "ts-shape": ["rg-explicit"] },
    } as unknown as BlueprintDefinition;

    expect(
      resolveRelationAssignedGroupIdsForShape("ts-shape", blueprint, {
        linkedShapeKeySet: new Set(["ts-shape"]),
        tsShapeKeySet: new Set(["ts-shape"]),
      })
    ).toEqual(["rg-explicit"]);
  });
});

describe("relation overlay error badges", () => {
  it("emits warning badge output when cache entry has relation error", () => {
    const groupId = "group-err";
    const blueprint = {
      ruleGroups: [
        {
          id: groupId,
          name: "Activities",
          rules: [
            {
              id: "r1",
              expression: "activities_count > 0",
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "activities",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "Activity", version: "v1" },
                  relationLinkProperty: "asset",
                },
              ],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-a": [groupId] },
    } as unknown as BlueprintDefinition;

    const cache = new Map([
      [
        "shape-a:Activity",
        {
          error: {
            message: "DMS timeout",
            view: "rs:Activity",
            linkProperty: "asset",
          },
        },
      ],
    ]);

    const outputs = buildRelationBadgeOutputsFromCache(
      "shape-a",
      blueprint,
      cache,
      new Map(),
      { space: "cdf_cdm", externalId: "asset-1" },
      { linkedShapeKeySet: new Set(["shape-a"]) }
    );

    expect(outputs).toHaveLength(1);
    expect(outputs[0]?.relationError?.message).toBe("DMS timeout");
    expect(outputs[0]?.metadata?.relationBadgeOverlay).toBe("true");
  });
});

describe("resolveAssetRefFromKonvaNode", () => {
  it("returns null when node has no asset attrs and no parent file", () => {
    const node = {
      attrs: { id: "plain-shape" },
      getAttr: (name: string) => (name === "id" ? "plain-shape" : undefined),
    } as never;
    expect(resolveAssetRefFromKonvaNode(node, undefined)).toBeNull();
    expect(resolveAssetRefFromKonvaNode).toBeDefined();
  });
});

describe("resolveAssetRefForShapeKeyFromBlueprint", () => {
  it("walks parentFileId chain to resolve asset ref", () => {
    const blueprint = {
      ornateShapes: [
        { attrs: { id: "file-1", type: "FILE_URL", coreAssetExternalId: "asset-parent" } },
        { attrs: { id: "annot-1", parentFileId: "file-1" } },
      ],
    } as unknown as BlueprintDefinition;

    expect(resolveAssetRefForShapeKeyFromBlueprint(blueprint, "annot-1")).toEqual({
      space: "cdf_cdm",
      externalId: "asset-parent",
    });
  });
});

describe("konva stage enrichment and collection", () => {
  beforeEach(() => {
    clearRelationOverlayLookupCaches();
  });

  function mockStage(nodes: Array<Record<string, unknown>>) {
    return {
      find: (selector: string) => {
        if (selector !== ".drawing") return [];
        return nodes.map((attrs) => ({
          attrs,
          id: () => String(attrs.id ?? ""),
          getAttr: (name: string) => attrs[name],
        }));
      },
      findOne: (selector: string) => {
        const id = selector.replace("#", "");
        const hit = nodes.find((n) => String(n.id) === id);
        if (!hit) return undefined;
        return {
          attrs: hit,
          getAttr: (name: string) => hit[name],
        };
      },
    };
  }

  it("enrichShapeLinkedRefFromKonvaStage adds asset links from stage drawing nodes", () => {
    const stage = mockStage([
      { id: "shape-1", coreAssetExternalId: "asset-1", coreAssetSpace: "sp_a" },
      { id: "shape-ts", coreTimeseriesExternalId: "ts-1", coreAssetExternalId: "asset-2" },
    ]) as never;
    const into = new Map<string, { space: string; externalId: string; resourceType: "asset" }>();
    const enriched = enrichShapeLinkedRefFromKonvaStage(stage, into);
    expect(enriched).toBe(1);
    expect(into.get("shape-1")).toMatchObject({
      externalId: "asset-1",
      resourceType: "asset",
    });
    expect(into.has("shape-ts")).toBe(false);
  });

  it("collectAssetDrawingShapeKeysFromStage returns keys for asset-linked drawings", () => {
    const stage = mockStage([
      { id: "shape-1", coreAssetExternalId: "asset-1" },
      { id: "shape-plain" },
    ]) as never;
    expect(collectAssetDrawingShapeKeysFromStage(stage)).toEqual(["shape-1"]);
  });

  it("collectDiagramAnnotationDrawingShapeKeysFromStage filters diagram annotations", () => {
    const stage = mockStage([
      { id: "annot-1", parentFileId: "file-1", coreAssetExternalId: "asset-1" },
      { id: "asset-box", coreAssetExternalId: "asset-2" },
    ]) as never;
    expect(collectDiagramAnnotationDrawingShapeKeysFromStage(stage)).toEqual(["annot-1"]);
  });

  it("linkedShapeKeysForRelationOverlay merges export and live stage keys", () => {
    const blueprint = {
      ornateShapes: [
        {
          attrs: {
            id: "annot-export",
            parentFileId: "file-1",
            coreAssetExternalId: "asset-1",
          },
        },
      ],
    } as unknown as BlueprintDefinition;
    const stage = mockStage([
      { id: "annot-live", parentFileId: "file-2", coreAssetExternalId: "asset-2" },
    ]) as never;
    const keys = linkedShapeKeysForRelationOverlay(blueprint, stage);
    expect(keys.has("annot-export")).toBe(true);
    expect(keys.has("annot-live")).toBe(true);
  });

  it("findDrawingNodeForShapeKey uses stage drawing index", () => {
    const stage = mockStage([{ id: "shape-1", coreAssetExternalId: "asset-1" }]) as never;
    const node = findDrawingNodeForShapeKey(stage, "shape-1");
    expect(node).toBeDefined();
    expect(findDrawingNodeForShapeKey(undefined, "shape-1")).toBeUndefined();
  });
});

describe("relation filter bindings and disabled rules", () => {
  it("filters instances using relationFilterBindings before rule eval", () => {
    const groupId = "group-filter";
    const blueprint = {
      ruleGroups: [
        {
          id: groupId,
          name: "Filtered",
          rules: [
            {
              id: "r1",
              expression: "workOrders_count > 0",
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "workOrders",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
                  relationLinkProperty: "asset",
                  relationFilterBindings: [{ property: "status" }],
                },
              ],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-a": [groupId] },
    } as unknown as BlueprintDefinition;

    const cache = new Map([
      [
        "shape-a:WorkOrder",
        {
          instances: [
            { space: "a", externalId: "1", version: 1, properties: { status: "open" } },
            { space: "a", externalId: "2", version: 1, properties: {} },
          ],
        },
      ],
    ]);

    const outputs = buildRelationBadgeOutputsFromCache(
      "shape-a",
      blueprint,
      cache,
      new Map(),
      { space: "cdf_cdm", externalId: "asset-1" },
      { linkedShapeKeySet: new Set(["shape-a"]) }
    );
    expect(outputs).toHaveLength(1);
    expect(outputs[0]?.relationCount).toBe(1);
  });

  it("skips disabled rules when evaluating relation expressions", () => {
    const groupId = "group-disabled-rule";
    const blueprint = {
      ruleGroups: [
        {
          id: groupId,
          name: "WO",
          rules: [
            {
              id: "disabled",
              enabled: false,
              expression: "workOrders_count > 0",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "workOrders",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
                  relationLinkProperty: "asset",
                },
              ],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-a": [groupId] },
    } as unknown as BlueprintDefinition;

    const cache = new Map([
      ["shape-a:WorkOrder", { instances: [{ space: "a", externalId: "1", version: 1 }] }],
    ]);

    expect(
      buildFiredRelationAlertOutputsFromCache(
        "shape-a",
        blueprint,
        cache,
        new Map(),
        { space: "cdf_cdm", externalId: "asset-1" },
        { linkedShapeKeySet: new Set(["shape-a"]), konvaAssetLinked: true }
      )
    ).toEqual([]);
  });
});

describe("blueprint export shape key collectors", () => {
  const blueprint = {
    ornateShapes: [
      {
        attrs: {
          id: "annot-1",
          parentFileId: "file-1",
          coreAssetExternalId: "asset-1",
        },
      },
      {
        attrs: {
          id: "ts-parent",
          parentFileId: "file-1",
          coreAssetExternalId: "asset-1",
          coreTimeseriesExternalId: "ts-1",
          parentAssetShapeId: "asset-box",
        },
      },
      { attrs: { id: "asset-1", coreAssetExternalId: "asset-1" } },
      { attrs: { id: "ts-1", coreTimeseriesExternalId: "ts-1" } },
      { attrs: { id: "file-1", coreFileExternalId: "file-1" } },
    ],
  } as unknown as BlueprintDefinition;

  it("collects diagram annotation, linked, and timeseries shape keys", () => {
    expect(linkedDiagramAnnotationShapeKeysFromBlueprintExport(blueprint)).toEqual(
      new Set(["annot-1"])
    );
    expect(linkedShapeKeysFromBlueprintExport(blueprint)).toEqual(
      new Set(["annot-1", "ts-parent", "asset-1", "ts-1", "file-1"])
    );
    expect(timeseriesShapeKeysFromBlueprint(blueprint)).toEqual(new Set(["ts-parent", "ts-1"]));
    expect(linkedShapeKeysForRelationOverlay(blueprint, undefined)).toEqual(new Set(["annot-1"]));
  });
});

describe("computeRelationOverlayForNode", () => {
  it("returns empty result without asset ref or blueprint", () => {
    expect(computeRelationOverlayForNode("shape-a", undefined, new Map(), new Map(), null)).toEqual(
      { badgeOutputs: [], fill: undefined, alertOutputs: [] }
    );
  });

  it("emits error badge when cache entry has error", () => {
    const groupId = "group-err";
    const blueprint = {
      ruleGroups: [
        {
          id: groupId,
          name: "WO",
          rules: [
            {
              id: "r1",
              expression: "workOrders_count > 0",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "workOrders",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
                  relationLinkProperty: "asset",
                },
              ],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-a": [groupId] },
    } as unknown as BlueprintDefinition;
    const cache = new Map([
      [
        "shape-a:WorkOrder",
        {
          error: {
            message: "DMS unavailable",
            view: "rs:WorkOrder",
            linkProperty: "asset",
          },
          instances: [],
        },
      ],
    ]);
    const result = computeRelationOverlayForNode(
      "shape-a",
      blueprint,
      cache,
      new Map(),
      { space: "cdf_cdm", externalId: "asset-1" },
      { linkedShapeKeySet: new Set(["shape-a"]) }
    );
    expect(result.badgeOutputs[0]?.relationError?.message).toBe("DMS unavailable");
  });

  it("sets fill when a relation rule fires", () => {
    const groupId = "group-fill";
    const blueprint = {
      ruleGroups: [
        {
          id: groupId,
          name: "WO",
          rules: [
            {
              id: "r1",
              expression: "workOrders_count > 0",
              output: { fill: "#ff0000" },
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "workOrders",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
                  relationLinkProperty: "asset",
                },
              ],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-a": [groupId] },
    } as unknown as BlueprintDefinition;
    const cache = new Map([
      [
        "shape-a:WorkOrder",
        { instances: [{ space: "a", externalId: "1", version: 1, properties: {} }] },
      ],
    ]);
    const result = computeRelationOverlayForNode(
      "shape-a",
      blueprint,
      cache,
      new Map(),
      { space: "cdf_cdm", externalId: "asset-1" },
      { linkedShapeKeySet: new Set(["shape-a"]) }
    );
    expect(result.fill).toBe("#ff0000");
    expect(result.alertOutputs.length).toBeGreaterThan(0);
  });
});

describe("stage drawing collectors", () => {
  it("collects asset and diagram annotation drawing keys from stage", () => {
    const annotation = {
      id: () => "annot-1",
      attrs: { id: "annot-1", parentFileId: "file-1", coreAssetExternalId: "a-1" },
    };
    const assetDrawing = {
      id: () => "asset-draw",
      attrs: { id: "asset-draw", coreAssetExternalId: "a-1" },
    };
    const stage = {
      find: (selector: string) => (selector === ".drawing" ? [annotation, assetDrawing] : []),
    } as never;

    clearRelationOverlayLookupCaches();
    expect(collectDiagramAnnotationDrawingShapeKeysFromStage(stage)).toContain("annot-1");
    expect(collectAssetDrawingShapeKeysFromStage(stage)).toContain("asset-draw");
  });

  it("skips groups in disabled-only bundles during overlay eval", () => {
    const groupId = "group-bundle-off";
    const blueprint = {
      ruleGroups: [
        {
          id: groupId,
          name: "WO",
          rules: [
            {
              id: "r1",
              expression: "workOrders_count > 0",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "workOrders",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
                  relationLinkProperty: "asset",
                },
              ],
            },
          ],
        },
      ],
      ruleBundles: [{ id: "b1", enabled: false, ruleGroupIds: [groupId] }],
      shapeRuleGroups: { "shape-a": [groupId] },
    } as unknown as BlueprintDefinition;
    const cache = new Map([
      ["shape-a:WorkOrder", { instances: [{ space: "a", externalId: "1", version: 1 }] }],
    ]);
    expect(
      computeRelationOverlayForNode(
        "shape-a",
        blueprint,
        cache,
        new Map(),
        { space: "cdf_cdm", externalId: "asset-1" },
        { linkedShapeKeySet: new Set(["shape-a"]) }
      ).fill
    ).toBeUndefined();
  });

  it("resolveRelationAssignedGroupIdsForShape skips bulk apply when shape is not linked", () => {
    const blueprint = {
      ruleGroups: [{ id: "rg-bulk", name: "Bulk", rules: [] }],
      ruleBundles: [{ id: "b1", enabled: true, bulkApply: true, ruleGroupIds: ["rg-bulk"] }],
      shapeRuleGroups: { "plain-shape": [] },
    } as unknown as BlueprintDefinition;
    expect(
      resolveRelationAssignedGroupIdsForShape("plain-shape", blueprint, {
        linkedShapeKeySet: new Set(["other"]),
      })
    ).toEqual([]);
  });

  it("resolveRelationEvalResult returns undefined for non-relation bindings", () => {
    expect(
      resolveRelationEvalResult(
        "shape-a",
        {
          space: "s",
          view: "v",
          version: "v1",
          property: "status",
          extractor: "METADATA",
        },
        {} as BlueprintDefinition,
        new Map(),
        new Map()
      )
    ).toBeUndefined();
  });

  it("resolveRelationAssignedGroupIdsForShape applies bulk when konvaAssetLinked is true", () => {
    const blueprint = {
      ruleGroups: [{ id: "rg-bulk", name: "Bulk", enabled: true, rules: [] }],
      ruleBundles: [
        { id: "b1", name: "Bundle", enabled: true, bulkApply: true, ruleGroupIds: ["rg-bulk"] },
      ],
      shapeRuleGroups: {},
    } as unknown as BlueprintDefinition;

    expect(
      resolveRelationAssignedGroupIdsForShape("annot-live", blueprint, {
        linkedShapeKeySet: new Set(),
        tsShapeKeySet: new Set(),
        konvaAssetLinked: true,
      })
    ).toEqual(["rg-bulk"]);
  });

  it("resolveAssetRefFromKonvaNode walks parent FILE_URL on stage", () => {
    const parent = {
      attrs: { id: "file-1", coreAssetExternalId: "asset-parent", coreAssetSpace: "sp_a" },
      getAttr: (name: string) => (name === "id" ? "file-1" : undefined),
    };
    const child = {
      attrs: { id: "annot-1", parentFileId: "file-1" },
      getAttr: (name: string) => (name === "parentFileId" ? "file-1" : undefined),
    };
    const stage = {
      findOne: (selector: string) => (selector === "#file-1" ? parent : undefined),
    } as never;

    expect(resolveAssetRefFromKonvaNode(child as never, stage)).toEqual({
      space: "sp_a",
      externalId: "asset-parent",
    });
  });

  it("enrichShapeLinkedRefFromKonvaStage skips when asset ref unchanged", () => {
    const stage = {
      find: () => [
        {
          attrs: { id: "shape-1", coreAssetExternalId: "asset-1", coreAssetSpace: "cdf_cdm" },
          id: () => "shape-1",
        },
      ],
    } as never;
    const into = new Map([
      ["shape-1", { space: "cdf_cdm", externalId: "asset-1", resourceType: "asset" as const }],
    ]);
    expect(enrichShapeLinkedRefFromKonvaStage(stage, into)).toBe(0);
  });

  it("computeRelationFillForNode returns undefined when no rule fires", () => {
    const groupId = "group-wo";
    const blueprint = {
      ruleGroups: [
        {
          id: groupId,
          name: "WO",
          enabled: true,
          rules: [
            {
              id: "r1",
              expression: "workOrders_count > 99",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "workOrders",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
                  relationLinkProperty: "asset",
                },
              ],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-a": [groupId] },
    } as unknown as BlueprintDefinition;
    const cache = new Map([
      ["shape-a:WorkOrder", { instances: [{ space: "a", externalId: "1", version: 1 }] }],
    ]);
    expect(
      computeRelationFillForNode(
        "shape-a",
        { space: "cdf_cdm", externalId: "asset-1" },
        blueprint,
        cache,
        new Map(),
        { linkedShapeKeySet: new Set(["shape-a"]) }
      )
    ).toBeUndefined();
  });

  it("buildFiredRelationAlertOutputsFromCache emits alert with relation error", () => {
    const groupId = "group-err";
    const blueprint = {
      ruleGroups: [
        {
          id: groupId,
          name: "WO",
          enabled: true,
          rules: [
            {
              id: "r1",
              expression: "workOrders_count > 0",
              output: { fill: "#f00" },
              propertyBinding: [
                {
                  space: "s",
                  view: "v",
                  version: "v1",
                  property: "workOrders",
                  extractor: "CURRENT_VALUE",
                  relationType: "reverse_direct",
                  relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
                  relationLinkProperty: "asset",
                },
              ],
            },
          ],
        },
      ],
      shapeRuleGroups: { "shape-a": [groupId] },
    } as unknown as BlueprintDefinition;
    const cache = new Map([
      [
        "shape-a:WorkOrder",
        {
          error: { message: "timeout", view: "rs:WorkOrder", linkProperty: "asset" },
          instances: [],
        },
      ],
    ]);
    const alerts = buildFiredRelationAlertOutputsFromCache(
      "shape-a",
      blueprint,
      cache,
      new Map(),
      { space: "cdf_cdm", externalId: "asset-1" },
      { linkedShapeKeySet: new Set(["shape-a"]), konvaAssetLinked: true }
    );
    expect(alerts[0]?.relationError?.message).toBe("timeout");
  });

  it("shapeKeysWithRelationCacheEntry returns keys with cache hits", () => {
    const cache = new Map([
      ["shape-a:WorkOrder", { instances: [] }],
      ["shape-b:Activity", { instances: [{ externalId: "1" }] }],
    ]);
    const keys = shapeKeysWithRelationCacheEntry(cache);
    expect(keys.has("shape-a")).toBe(true);
    expect(keys.has("shape-b")).toBe(true);
    expect(keys.has("shape-c")).toBe(false);
  });

  it("linkedShapeKeysFromBlueprintExport includes asset-linked ornate shapes", () => {
    const blueprint = {
      ornateShapes: [
        { attrs: { id: "shape-a", coreAssetExternalId: "asset-1", coreAssetSpace: "cdf_cdm" } },
      ],
      shapeRuleGroups: {},
    } as unknown as BlueprintDefinition;
    const keys = linkedShapeKeysFromBlueprintExport(blueprint);
    expect(keys.has("shape-a")).toBe(true);
  });

  it("resolveAssetRefForShapeKeyFromBlueprint resolves asset ref from ornate export", () => {
    const blueprint = {
      ornateShapes: [
        {
          attrs: {
            id: "shape-a",
            coreAssetExternalId: "asset-1",
            coreAssetSpace: "sp_assets",
          },
        },
      ],
    } as unknown as BlueprintDefinition;
    expect(resolveAssetRefForShapeKeyFromBlueprint(blueprint, "shape-a")).toEqual({
      space: "sp_assets",
      externalId: "asset-1",
    });
    expect(resolveAssetRefForShapeKeyFromBlueprint(blueprint, "missing")).toBeNull();
  });

  it("timeseriesShapeKeysFromBlueprint collects TS-linked ornate shapes", () => {
    const blueprint = {
      ornateShapes: [
        { attrs: { id: "ts-shape", coreTimeseriesExternalId: "ts-1" } },
        { attrs: { id: "asset-shape", coreAssetExternalId: "a-1" } },
      ],
    } as unknown as BlueprintDefinition;
    const keys = timeseriesShapeKeysFromBlueprint(blueprint);
    expect(keys.has("ts-shape")).toBe(true);
    expect(keys.has("asset-shape")).toBe(false);
  });

  it("clearRelationOverlayLookupCaches resets module caches between tests", () => {
    const blueprint = {
      ornateShapes: [{ attrs: { id: "shape-a", coreAssetExternalId: "asset-1" } }],
      shapeRuleGroups: { "shape-a": ["g1"] },
    } as unknown as BlueprintDefinition;
    linkedShapeKeysFromBlueprintExport(blueprint);
    clearRelationOverlayLookupCaches();
    const keys = linkedShapeKeysFromBlueprintExport(blueprint);
    expect(keys.has("shape-a")).toBe(true);
  });

  it("shapeRuleGroupsCacheSignature reuses signature for same shapeRuleGroups reference", () => {
    const blueprint = {
      ornateShapes: [{ attrs: { id: "shape-a", coreAssetExternalId: "asset-1" } }],
      shapeRuleGroups: { "shape-a": ["g1"] },
    } as unknown as BlueprintDefinition;
    const first = linkedShapeKeysForRelationOverlay(blueprint, undefined);
    const second = linkedShapeKeysForRelationOverlay(blueprint, undefined);
    expect(first.size).toBe(second.size);
  });

  it("findDrawingNodeForShapeKey uses cached drawing index on repeated lookups", () => {
    clearRelationOverlayLookupCaches();
    const stage = new Konva.Stage({
      container: document.createElement("div"),
      width: 200,
      height: 200,
    });
    const layer = new Konva.Layer();
    stage.add(layer);
    const drawing = new Konva.Rect({
      id: "shape-drawing",
      name: "drawing",
      width: 20,
      height: 20,
    });
    layer.add(drawing);

    const blueprint = {
      ornateShapes: [{ attrs: { id: "shape-drawing", coreAssetExternalId: "asset-1" } }],
      shapeRuleGroups: { "shape-drawing": ["g1"] },
    } as unknown as BlueprintDefinition;

    const first = findDrawingNodeForShapeKey(stage, "shape-drawing", blueprint.shapeRuleGroups);
    const second = findDrawingNodeForShapeKey(stage, "shape-drawing", blueprint.shapeRuleGroups);
    expect(first).toBe(second);
    expect(first?.id()).toBe("shape-drawing");
    stage.destroy();
  });

  it("resolveRelationEvalResult returns cache entry for reverse_direct binding", () => {
    const binding = {
      space: "s",
      view: "v",
      version: "v1",
      property: "workOrders",
      extractor: "METADATA",
      relationType: "reverse_direct" as const,
      relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
      relationLinkProperty: "asset",
    };
    const blueprint = {
      ornateShapes: [
        { attrs: { id: "shape-a", coreAssetExternalId: "asset-1", coreAssetSpace: "sp" } },
      ],
      shapeRuleGroups: { "shape-a": ["g1"] },
    } as unknown as BlueprintDefinition;
    const cache = new Map([["shape-a:WorkOrder", { instances: [{ externalId: "wo-1" }] }]]);
    const result = resolveRelationEvalResult(
      "shape-a",
      binding,
      blueprint,
      cache,
      new Map(),
      new Map([["shape-a", { space: "sp", externalId: "asset-1", resourceType: "asset" }]])
    );
    expect(result?.instances).toHaveLength(1);
  });

  it("lookupRelationCacheEntryForCandidates falls back to dedupe cache", () => {
    const binding = {
      space: "s",
      view: "v",
      version: "v1",
      property: "workOrders",
      extractor: "METADATA",
      relationType: "reverse_direct" as const,
      relationView: { space: "rs", externalId: "WorkOrder", version: "v1" },
      relationLinkProperty: "asset",
    };
    const assetRef = { space: "sp", externalId: "asset-1" };
    const dedupe = new Map([
      ["sp/asset-1|rs/WorkOrder/v1|asset", { instances: [{ externalId: "wo-dedupe" }] }],
    ]);
    const hit = lookupRelationCacheEntryForCandidates(
      ["shape-a", "shape-b"],
      binding,
      assetRef,
      new Map(),
      dedupe
    );
    expect((hit?.instances?.[0] as { externalId?: string } | undefined)?.externalId).toBe(
      "wo-dedupe"
    );
  });

  it("resolveExplicitRuleGroupIdsForShape inherits via live Konva parentFileId when shapeRuleGroups miss", () => {
    const groupId = "parent-file-group";
    const fileId = "file-parent-live";
    const shapeKey = "annot-live-child";
    const blueprint = {
      ruleGroups: [{ id: groupId, name: "Parent File Group" }],
      ornateShapes: [
        { attrs: { id: fileId, type: "FILE_URL" } },
        { attrs: { id: shapeKey, parentFileId: fileId } },
      ],
      shapeRuleGroups: { [fileId]: [groupId] },
    } as unknown as BlueprintDefinition;

    const stage = new Konva.Stage({
      container: document.createElement("div"),
      width: 200,
      height: 200,
    });
    const layer = new Konva.Layer();
    stage.add(layer);
    const drawing = new Konva.Rect({
      id: shapeKey,
      parentFileId: fileId,
      width: 20,
      height: 20,
    });
    layer.add(drawing);

    const result = resolveExplicitRuleGroupIdsForShape(blueprint, shapeKey, {}, stage);
    expect(result).toEqual([groupId]);
    stage.destroy();
  });
});
