/**
 * A draft left behind by an older build (1.3.1) holds items, and base hashes, in the shape that
 * build loaded and saved them. The current load repairs and normalises a definition (rule order is
 * the position, rule group tags recovered, linked shapes' assignments derived from the scope). A
 * difference that is only such a repair must never be a conflict, and the restore must keep the
 * repaired values, while real edits on both sides still conflict.
 */
import type { BlueprintDefinition, PropertyBinding, RuleGroup } from "@/Blueprint/typings";
import {
  type DraftBase,
  buildDraftBase,
  hashValue,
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

/** The base hashes exactly as 1.3.1 wrote them: every item hashed as loaded, nothing normalised. */
function baseWrittenBy131(d: BlueprintDefinition): DraftBase {
  const shapes: Record<string, string> = {};
  for (const s of d.ornateShapes) shapes[`s:${String(s.attrs.id)}`] = hashValue(s);
  const fields: Record<string, string> = {};
  const f = indexFields(d);
  for (const list of [
    f.ruleGroups,
    f.ruleBundles,
    f.timeSeriesTags,
    f.nonPDFFiles,
    f.shapeRuleGroups,
    f.styles,
    f.scalars,
  ]) {
    for (const item of list as { key: string; hash: string }[]) fields[item.key] = item.hash;
  }
  return { shapes, fields };
}

const draft = (
  base: DraftBase,
  local: BlueprintDefinition,
  over: Partial<PendingSaveDraft> = {}
): PendingSaveDraft => ({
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
  ...over,
});

/** As 1.3.1 loaded it: stored (sparse) orders, rule priorities as stored, no tags recovered. */
const loadedBy131 = def({
  ornateShapes: [rect("a"), chip, pump],
  ruleGroups: [
    group("g1", [rule("r1", TS_VIEW, { priority: 5 }), rule("r2", TS_VIEW)], { displayOrder: 3 }),
    group("g2", [rule("r3", TS_VIEW, { priority: 2 })], { displayOrder: 7 }),
    group("g3", [rule("r4", ASSET_VIEW)], { displayOrder: 9 }),
  ],
  ruleBundles: [{ id: "b1", name: "B", ruleGroupIds: ["g2", "g1"], displayOrder: 4 }],
  shapeRuleGroups: { chip: ["g1"], pump: ["g3"] },
});

/** The same DMS data as the current build loads it (renumbered, tags recovered, assignments derived). */
const loadedNow = def({
  ornateShapes: [rect("a"), chip, pump],
  ruleGroups: [
    group("g1", [rule("r1", TS_VIEW, { priority: 0 }), rule("r2", TS_VIEW, { priority: 1 })], {
      displayOrder: 0,
      tags: ["ts-1"],
    }),
    group("g2", [rule("r3", TS_VIEW, { priority: 0 })], { displayOrder: 1, tags: ["ts-1"] }),
    group("g3", [rule("r4", ASSET_VIEW, { priority: 0 })], { displayOrder: 2, tags: ["pump-1"] }),
  ],
  ruleBundles: [{ id: "b1", name: "B", ruleGroupIds: ["g1", "g2"], displayOrder: 0 }],
  shapeRuleGroups: { chip: ["g1", "g2"], pump: ["g3"] },
});

const groupOf = (d: BlueprintDefinition, id: string) => d.ruleGroups?.find((g) => g.id === id);

describe("a draft written by 1.3.1, restored by the current build", () => {
  /** The user moved a shape, renamed a rule and (by a 1.3.1 switch) changed the chip's groups. */
  const edited131 = def({
    ...loadedBy131,
    ornateShapes: [rect("a", { x: 50 }), chip, pump],
    ruleGroups: [
      group("g1", [rule("r1", TS_VIEW, { priority: 5 }), rule("r2", TS_VIEW, { name: "Mine" })], {
        displayOrder: 3,
      }),
      loadedBy131.ruleGroups?.[1] as RuleGroup,
      group("g3", [rule("r4", ASSET_VIEW, { expression: "x > 5" })], { displayOrder: 9 }),
    ],
    shapeRuleGroups: { chip: ["g2"], pump: ["g3"] },
  });

  it("does not report the load's repairs as conflicts", () => {
    const r = mergeDraftOntoServer(loadedNow, draft(baseWrittenBy131(loadedBy131), edited131), {
      kinds,
    });

    expect(r.conflicts).toEqual([]);
  });

  it("restores the user's real edits on top of the repaired server values", () => {
    const r = mergeDraftOntoServer(loadedNow, draft(baseWrittenBy131(loadedBy131), edited131), {
      kinds,
    });

    expect(r.merged.ornateShapes.find((s) => s.attrs.id === "a")?.attrs.x).toBe(50);
    const g1 = groupOf(r.merged, "g1");
    expect(g1?.rules?.map((x) => x.name)).toEqual(["r1", "Mine"]);
    // The repairs stay: order is the position, recovered tags are kept.
    expect(r.merged.ruleGroups?.map((g) => g.displayOrder)).toEqual([0, 1, 2]);
    expect(g1?.rules?.map((x) => x.priority)).toEqual([0, 1]);
    expect(g1?.tags).toEqual(["ts-1"]);
    const g3 = groupOf(r.merged, "g3");
    expect(g3?.tags).toEqual(["pump-1"]);
    expect(g3?.rules?.[0]?.expression).toBe("x > 5");
    expect(r.merged.ruleBundles?.[0]?.ruleGroupIds).toEqual(["g1", "g2"]);
    // A linked shape's groups come from the scope, never from what an old draft stored.
    expect(r.merged.shapeRuleGroups?.chip).toEqual(["g1", "g2"]);
  });

  it("still asks when someone else really changed the same rule group", () => {
    const theirs = def({
      ...loadedNow,
      ruleGroups: [
        group(
          "g1",
          [
            rule("r1", TS_VIEW, { priority: 0 }),
            rule("r2", TS_VIEW, { priority: 1, name: "Theirs" }),
          ],
          { displayOrder: 0, tags: ["ts-1"] }
        ),
        ...(loadedNow.ruleGroups ?? []).slice(1),
      ],
    });

    const r = mergeDraftOntoServer(theirs, draft(baseWrittenBy131(loadedBy131), edited131), {
      kinds,
    });

    expect(r.conflicts.map((c) => c.key)).toEqual(["rg:g1"]);
  });

  it("restores nothing when the draft only differs from the server by repairs", () => {
    const untouched = def({ ...loadedBy131, shapeRuleGroups: { chip: ["g2"], pump: ["g3"] } });

    const r = mergeDraftOntoServer(loadedNow, draft(baseWrittenBy131(loadedBy131), untouched), {
      kinds,
    });

    expect(r.conflicts).toEqual([]);
    expect(r.nothingToRestore).toBe(true);
  });
});

describe("a draft written by the current build", () => {
  it("does not conflict when the interrupted save landed and only reads back normalised", () => {
    // The save added g4 for the chip (no stored order yet) and landed; the page was gone before
    // DMS confirmed it. The reload numbers it by position and derives the chip's groups.
    const before = loadedNow;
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
        group("g4", [rule("r9", TS_VIEW, { priority: 0 })], { displayOrder: 3, tags: ["ts-1"] }),
      ],
      shapeRuleGroups: { chip: ["g1", "g2", "g4"], pump: ["g3"] },
    });

    const r = mergeDraftOntoServer(reloaded, draft(buildDraftBase(before), payload), { kinds });

    expect(r.conflicts).toEqual([]);
    expect(r.nothingToRestore).toBe(true);
  });

  it("treats a stored stroke width of 2 and the canvas leaving it out as the same shape", () => {
    // Loaded with strokeWidth 2; the canvas export leaves Konva's default out. Someone else moved it.
    const loaded = def({ ornateShapes: [rect("a", { strokeWidth: 2 }), rect("b")] });
    const local = def({ ornateShapes: [rect("a"), rect("b", { x: 4 })] });
    const server = def({ ornateShapes: [rect("a", { strokeWidth: 2, x: 9 }), rect("b")] });

    const r = mergeDraftOntoServer(server, draft(buildDraftBase(loaded), local));

    expect(r.conflicts).toEqual([]);
    expect(r.merged.ornateShapes.map((s) => s.attrs.x)).toEqual([9, 4]);
  });

  it("reads a shape loaded from DMS and the same shape exported by the canvas as unchanged", () => {
    // The canvas export (what the base and the draft hold) leaves out the top-level id, an empty
    // children list and Konva's defaults; the DMS load has all three. Nothing changed on the server.
    const exported = (id: string, extra: Record<string, unknown> = {}): OrnateShapeObject =>
      ({ className: "Rect", attrs: { id, type: "RECT", x: 12, y: 5, ...extra } }) as never;
    const fromDms = (id: string): OrnateShapeObject =>
      ({
        id,
        className: "Rect",
        attrs: {
          id,
          type: "RECT",
          x: 12,
          y: 5,
          rotation: 0,
          scaleX: 1,
          scaleY: 1,
          skewX: 0,
          offsetY: 0,
          strokeWidth: 2,
        },
        children: [],
      }) as never;
    const exportedBefore = def({ ornateShapes: [exported("a"), exported("b")] });
    const local = def({ ornateShapes: [exported("a"), exported("b", { fill: "blue" })] });
    const server = def({ ornateShapes: [fromDms("a"), fromDms("b")] });

    const r = mergeDraftOntoServer(server, draft(buildDraftBase(exportedBefore), local));

    expect(r.conflicts).toEqual([]);
    expect(r.nothingToRestore).toBe(false);
    expect(r.merged.ornateShapes.find((s) => s.attrs.id === "b")?.attrs.fill).toBe("blue");
  });

  it("still asks when the DMS copy really differs from the base", () => {
    const exported = def({
      ornateShapes: [{ className: "Rect", attrs: { id: "a", type: "RECT", x: 1 } } as never],
    });
    const local = def({
      ornateShapes: [{ className: "Rect", attrs: { id: "a", type: "RECT", x: 2 } } as never],
    });
    const server = def({
      ornateShapes: [
        {
          id: "a",
          className: "Rect",
          attrs: { id: "a", type: "RECT", x: 3, rotation: 0 },
          children: [],
        } as never,
      ],
    });

    const r = mergeDraftOntoServer(server, draft(buildDraftBase(exported), local));

    expect(r.conflicts.map((c) => c.key)).toEqual(["s:a"]);
  });
});

describe("conflict labels", () => {
  it("names the shape a rule assignment or default style belongs to", () => {
    const f = indexFields(
      def({
        ornateShapes: [rect("free", { text: "Pump P-101", type: "TEXT" })],
        shapeRuleGroups: { free: ["g1"] },
        defaultStyleAttributesByOrnateShapeId: { free: { fill: "red" } },
      })
    );

    expect(f.shapeRuleGroups[0]?.label).toBe("Rule groups of TEXT: Pump P-101");
    expect(f.styles[0]?.label).toBe("Default style of TEXT: Pump P-101");
  });

  it("never leaves a label blank", () => {
    const f = indexFields(
      def({
        ruleGroups: [group("g-empty", [], { name: "" })],
        ruleBundles: [{ id: "b-empty", name: "", ruleGroupIds: [] }],
      })
    );

    expect(f.ruleGroups[0]?.label).toBe("Rule group: g-empty");
    expect(f.ruleBundles[0]?.label).toBe("Rule bundle: b-empty");

    const loaded = def({ ornateShapes: [rect("x", { type: "" })] });
    const r = mergeDraftOntoServer(
      def({ ornateShapes: [rect("x", { type: "", x: 2 })] }),
      draft(buildDraftBase(loaded), def({ ornateShapes: [rect("x", { type: "", x: 3 })] }))
    );
    expect(r.conflicts).toHaveLength(1);
    expect(r.conflicts[0]?.label.trim()).not.toBe("");
  });
});
