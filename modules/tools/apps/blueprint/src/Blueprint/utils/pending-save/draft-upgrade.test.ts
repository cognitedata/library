import type { BlueprintDefinition, PropertyBinding, RuleGroup } from "@/Blueprint/typings";
import {
  type DraftBase,
  buildDraftBase,
  indexFields,
} from "@/Blueprint/utils/pending-save/draft-base";
import { mergeDraftOntoServer } from "@/Blueprint/utils/pending-save/draft-merge";
import type { PendingSaveDraft } from "@/Blueprint/utils/pending-save/draft-store";
import type { OrnateShapeObject } from "@/ornate/ornate";
import { describe, expect, it } from "vitest";

const TS_VIEW = { space: "cdf_cdm", view: "CogniteTimeSeries", version: "v1" };
const ASSET_VIEW = { space: "sp", view: "Pump", version: "v1" };
const kinds = new Map([
  ["cdf_cdm:CogniteTimeSeries/v1", "timeseries" as const],
  ["sp:Pump/v1", "asset" as const],
]);

const binding = (view: typeof TS_VIEW, property: string) =>
  ({ ...view, property, extractor: "CURRENT_VALUE" }) as PropertyBinding;

type RuleLike = Record<string, unknown> & { id: string };
const rule = (id: string, view: typeof TS_VIEW, over: Record<string, unknown> = {}): RuleLike => ({
  id,
  name: id,
  type: "single",
  expression: "x > 1",
  output: { fill: "red" },
  propertyBinding: [binding(view, view === TS_VIEW ? "latest_value" : "x")],
  ...over,
});

const group = (id: string, rules: RuleLike[], over: Record<string, unknown> = {}): RuleGroup =>
  ({ id, name: id, rules, ...over }) as unknown as RuleGroup;

const rect = (id: string, extra: Record<string, unknown> = {}): OrnateShapeObject =>
  ({ className: "Rect", attrs: { id, type: "RECT", x: 0, y: 0, ...extra }, children: [] }) as never;
const chip = rect("chip", { type: "TIMESERIES", coreTimeseriesExternalId: "ts-1" });
const pump = rect("pump", { manualLink: "asset", coreAssetExternalId: "pump-1" });

const def = (over: Partial<BlueprintDefinition> = {}): BlueprintDefinition => ({
  externalId: "bp1",
  name: "My blueprint",
  createdBy: { email: "a@x.com", role: "editor" } as never,
  lastOpened: 1,
  nonPDFFiles: [],
  ornateShapes: [],
  timeSeriesTags: [],
  ruleGroups: [],
  ruleBundles: [],
  shapeRuleGroups: {},
  ...over,
});

const draft = (base: DraftBase, local: BlueprintDefinition): PendingSaveDraft => ({
  version: 1,
  scope: "s",
  blueprintExternalId: "bp1",
  sessionId: "dead",
  changeSeq: 1,
  writtenAt: 1,
  heartbeatAt: 1,
  definition: local,
  base,
  keepServerIds: [],
  ruleGraphTrusted: true,
});

const loadedNow = def({
  ornateShapes: [rect("a"), chip, pump],
  ruleGroups: [
    group("g1", [rule("r1", TS_VIEW, { priority: 0 })], { displayOrder: 0, tags: ["ts-1"] }),
    group("g3", [rule("r4", ASSET_VIEW, { priority: 0 })], { displayOrder: 1, tags: ["pump-1"] }),
  ],
  ruleBundles: [],
  shapeRuleGroups: { chip: ["g1"], pump: ["g3"] },
});

describe("a draft written by the current build", () => {
  it("does not conflict when the interrupted save landed and only reads back normalised", () => {
    const payload = def({
      ...loadedNow,
      ruleGroups: [
        ...(loadedNow.ruleGroups ?? []),
        group("g4", [rule("r9", TS_VIEW)], { tags: ["ts-1"] }),
      ],
    });
    const reloaded = def({
      ...loadedNow,
      ruleGroups: [
        ...(loadedNow.ruleGroups ?? []),
        group("g4", [rule("r9", TS_VIEW, { priority: 0 })], { displayOrder: 2, tags: ["ts-1"] }),
      ],
      shapeRuleGroups: { chip: ["g1", "g4"], pump: ["g3"] },
    });

    const r = mergeDraftOntoServer(reloaded, draft(buildDraftBase(loadedNow), payload), { kinds });
    expect(r.conflicts).toEqual([]);
    expect(r.nothingToRestore).toBe(true);
  });

  it("treats Konva defaults as unchanged and still flags real server diffs as conflicts", () => {
    const loaded = def({ ornateShapes: [rect("a", { strokeWidth: 2 }), rect("b")] });
    const local = def({ ornateShapes: [rect("a"), rect("b", { x: 4 })] });
    const server = def({ ornateShapes: [rect("a", { strokeWidth: 2, x: 9 }), rect("b")] });
    const r = mergeDraftOntoServer(server, draft(buildDraftBase(loaded), local));
    expect(r.conflicts).toEqual([]);
    expect(r.merged.ornateShapes.map((s) => s.attrs.x)).toEqual([9, 4]);

    const conflict = mergeDraftOntoServer(
      def({ ornateShapes: [rect("a", { x: 3 })] }),
      draft(
        buildDraftBase(def({ ornateShapes: [rect("a", { x: 1 })] })),
        def({ ornateShapes: [rect("a", { x: 2 })] })
      )
    );
    expect(conflict.conflicts.map((c) => c.key)).toEqual(["s:a"]);
  });
});

describe("conflict labels", () => {
  it("names shapes and never leaves labels blank", () => {
    const f = indexFields(
      def({
        ornateShapes: [rect("free", { text: "Pump P-101", type: "TEXT" })],
        shapeRuleGroups: { free: ["g1"] },
        defaultStyleAttributesByOrnateShapeId: { free: { fill: "red" } },
        ruleGroups: [group("g-empty", [], { name: "" })],
        ruleBundles: [{ id: "b-empty", name: "", ruleGroupIds: [] }],
      })
    );
    expect(f.shapeRuleGroups[0]?.label).toBe("Rule groups of TEXT: Pump P-101");
    expect(f.styles[0]?.label).toBe("Default style of TEXT: Pump P-101");
    expect(f.ruleGroups[0]?.label).toBe("Rule group: g-empty");
    expect(f.ruleBundles[0]?.label).toBe("Rule bundle: b-empty");
  });
});
