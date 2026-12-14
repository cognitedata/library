/**
 * A refresh while a save is in flight (or while edits wait for autosave) must not lose the changes:
 * the page keeps a local draft, and the next load merges it onto what DMS holds now.
 *
 * Covers the data side (draft store + adoption + merge). The page wiring is in BlueprintPage.
 */
import type { BlueprintDefinition, BlueprintReference } from "@/Blueprint/typings";
import {
  applyPendingDrafts,
  releaseRestore,
  resolveRestore,
} from "@/Blueprint/utils/pending-save/draft-adopt";
import { buildDraftBase } from "@/Blueprint/utils/pending-save/draft-base";
import {
  DraftStore,
  type PendingSaveDraft,
  createMemoryBackend,
  draftKey,
} from "@/Blueprint/utils/pending-save/draft-store";
import { markMissingBlueprint } from "@/Blueprint/utils/pending-save/missing-blueprint";
import type { OrnateShapeObject } from "@/ornate/ornate";
import { beforeEach, describe, expect, it } from "vitest";

// The open-restore registry is module state: every test gets its own scope.
let SCOPE = "https://api|proj|me@x.com";
let scopeCounter = 0;
beforeEach(() => {
  scopeCounter += 1;
  SCOPE = `https://api|proj|me${scopeCounter}@x.com`;
});

const shape = (id: string, extra: Record<string, unknown> = {}): OrnateShapeObject =>
  ({ className: "Rect", attrs: { id, type: "RECT", x: 0, y: 0, ...extra }, children: [] }) as never;

const def = (
  shapes: OrnateShapeObject[],
  over: Partial<BlueprintDefinition> = {}
): BlueprintDefinition => ({
  externalId: "bp1",
  name: "My blueprint",
  createdBy: { email: "a@x.com", role: "editor" } as never,
  lastOpened: 1,
  nonPDFFiles: [],
  ornateShapes: shapes,
  timeSeriesTags: [],
  ruleGroups: [],
  ruleBundles: [],
  shapeRuleGroups: {},
  ...over,
});

const reference = { externalId: "bp1", name: "My blueprint" } as unknown as BlueprintReference;

/** What the page that was refreshed left behind. */
const leftBehind = (
  base: BlueprintDefinition | null,
  local: BlueprintDefinition,
  over: Partial<PendingSaveDraft> = {}
) =>
  ({
    version: 1,
    scope: SCOPE,
    blueprintExternalId: "bp1",
    sessionId: "previous-page-load",
    changeSeq: 1,
    writtenAt: Date.now() - 120_000,
    heartbeatAt: Date.now() - 120_000, // stale: that page is gone
    definition: local,
    base: base ? buildDraftBase(base) : null,
    keepServerIds: [],
    ruleGraphTrusted: true,
    ...over,
  }) satisfies PendingSaveDraft;

const newStore = () => new DraftStore(createMemoryBackend());
const ids = (d: BlueprintDefinition) => d.ornateShapes.map((s) => String(s.attrs.id));
const load = (store: DraftStore, server: BlueprintDefinition) =>
  applyPendingDrafts({
    store,
    scope: SCOPE,
    loaded: { definition: server, reference },
    canRestore: true,
  });

describe("refresh mid-save", () => {
  const saved = def([shape("a"), shape("b")]);

  it("restores the edits of a save that never reached DMS", async () => {
    const store = newStore();
    await store.write(leftBehind(saved, def([shape("a", { x: 9 }), shape("b"), shape("new")])));

    const result = await load(store, saved);

    expect(result.restore?.conflicts).toEqual([]);
    expect(ids(result.definition)).toEqual(["a", "b", "new"]);
    expect(result.definition.ornateShapes[0].attrs.x).toBe(9);
    expect(result.restore?.restoredCount).toBe(2);
  });

  it("does nothing when the interrupted save did reach DMS", async () => {
    const store = newStore();
    const local = def([shape("a"), shape("b"), shape("new")]);
    await store.write(leftBehind(saved, local));

    const result = await load(store, local); // DMS already has it

    expect(result.restore).toBeUndefined();
    expect(result.definition).toBe(local);
    expect(await store.listForBlueprint(SCOPE, "bp1")).toEqual([]); // the draft is cleaned up
  });

  it("keeps shapes other users saved in the meantime (never saves the local copy over them)", async () => {
    const store = newStore();
    await store.write(leftBehind(saved, def([shape("a"), shape("mine")]))); // deleted b, added mine
    const server = def([shape("a"), shape("b"), shape("theirs")]);

    const result = await load(store, server);

    expect(result.restore?.conflicts).toEqual([]);
    expect(ids(result.definition)).toEqual(["a", "mine", "theirs"]);
  });

  it("asks only about items both sides changed, and applies the choice per item", async () => {
    const store = newStore();
    await store.write(leftBehind(saved, def([shape("a", { x: 1 }), shape("b", { x: 1 })])));
    const server = def([shape("a", { x: 2 }), shape("b")]); // someone else moved a

    const result = await load(store, server);
    const restore = result.restore;
    expect(restore?.conflicts.map((c) => c.kind)).toEqual(["shape"]);
    expect(restore?.conflicts).toHaveLength(1);
    const conflictKey = restore?.conflicts[0].key as string;

    const keepMine = resolveRestore(restore as never, new Set([conflictKey]));
    expect(keepMine.ornateShapes.find((s) => s.attrs.id === "a")?.attrs.x).toBe(1);
    const loseMine = resolveRestore(restore as never, new Set());
    expect(loseMine.ornateShapes.find((s) => s.attrs.id === "a")?.attrs.x).toBe(2);
    // b was only changed by the user: restored either way.
    expect(loseMine.ornateShapes.find((s) => s.attrs.id === "b")?.attrs.x).toBe(1);
  });

  it("survives a second refresh before the restore was finalized", async () => {
    const store = newStore();
    await store.write(leftBehind(saved, def([shape("a"), shape("b"), shape("new")])));

    const first = await load(store, saved);
    // A refetch (or a reload) before the page took the changes over: same result, nothing lost.
    const second = await load(store, saved);

    expect(ids(first.definition)).toEqual(["a", "b", "new"]);
    expect(ids(second.definition)).toEqual(["a", "b", "new"]);
  });

  it("drops the adopted draft once the restore is released", async () => {
    const store = newStore();
    await store.write(leftBehind(saved, def([shape("a")])));
    const result = await load(store, saved);
    expect(result.restore).toBeDefined();

    await releaseRestore(store, SCOPE, "bp1", result.restore?.drafts ?? []);

    expect(await store.listForBlueprint(SCOPE, "bp1")).toEqual([]);
    expect((await load(store, saved)).restore).toBeUndefined();
  });

  it("does not restore into a blueprint someone deleted, and says so", async () => {
    const store = newStore();
    await store.write(leftBehind(saved, def([shape("a")])));
    const missing = def([]);
    markMissingBlueprint(missing);

    const result = await load(store, missing);

    expect(result.restore).toBeUndefined();
    expect(result.notice).toBe("blueprint-missing");
  });

  it("restores a never-saved blueprint whole", async () => {
    const store = newStore();
    await store.write(leftBehind(null, def([shape("a"), shape("b")])));
    const missing = def([]);
    markMissingBlueprint(missing);

    const result = await load(store, missing);

    expect(ids(result.definition)).toEqual(["a", "b"]);
  });

  it("leaves the draft alone and explains when the user cannot edit anymore", async () => {
    const store = newStore();
    await store.write(leftBehind(saved, def([shape("a")])));

    const result = await applyPendingDrafts({
      store,
      scope: SCOPE,
      loaded: { definition: saved, reference },
      canRestore: false,
    });

    expect(result.restore).toBeUndefined();
    expect(result.notice).toBe("no-edit-access");
    expect(await store.listForBlueprint(SCOPE, "bp1")).toHaveLength(1);
  });

  it("compares with the scope a load gives and derives linked shapes' groups on the result", async () => {
    // A 1.3.1 page left a draft that adds g2 (every time series) and had switched the chip to g2
    // only. The current load derives the chip's groups from the scope.
    const tsRule = {
      id: "r",
      type: "single",
      expression: "latest_value > 1",
      output: { fill: "red" },
      propertyBinding: [
        {
          space: "cdf_cdm",
          view: "CogniteTimeSeries",
          version: "v1",
          property: "latest_value",
          extractor: "CURRENT_VALUE",
        },
      ],
    };
    const chip = shape("chip", { coreTimeseriesExternalId: "ts-1" });
    const g1 = { id: "g1", name: "One", rules: [{ ...tsRule, id: "r1" }] };
    const g2 = { id: "g2", name: "Two", rules: [{ ...tsRule, id: "r2" }] };
    const saved131 = def([chip], { ruleGroups: [g1] as never, shapeRuleGroups: { chip: ["g1"] } });
    const server = def([chip], {
      ruleGroups: [{ ...g1, displayOrder: 0, rules: [{ ...g1.rules[0], priority: 0 }] }] as never,
      shapeRuleGroups: { chip: ["g1"] },
    });
    const store = newStore();
    await store.write(
      leftBehind(
        saved131,
        def([chip], { ruleGroups: [g1, g2] as never, shapeRuleGroups: { chip: ["g2"] } })
      )
    );
    const kindsFor = async () => new Map([["cdf_cdm:CogniteTimeSeries/v1", "timeseries" as const]]);

    const result = await applyPendingDrafts({
      store,
      scope: SCOPE,
      loaded: { definition: server, reference },
      canRestore: true,
      kindsFor,
    });

    expect(result.restore?.conflicts).toEqual([]);
    expect(result.definition.ruleGroups?.map((g) => `${g.id}:${g.displayOrder}`)).toEqual([
      "g1:0",
      "g2:1",
    ]);
    expect(result.definition.shapeRuleGroups?.chip).toEqual(["g1", "g2"]);
    const resolved = resolveRestore(result.restore as never, new Set());
    expect(resolved.shapeRuleGroups?.chip).toEqual(["g1", "g2"]);
  });

  it("never mixes drafts of other users or projects", async () => {
    const store = newStore();
    await store.write(leftBehind(saved, def([shape("a")]), { scope: `${SCOPE}-other` }));

    const result = await load(store, saved);

    expect(result.restore).toBeUndefined();
  });
});

describe("leave without saving", () => {
  it("does not bring the discarded changes back on the next visit", async () => {
    const store = newStore();
    const saved = def([shape("a")]);
    const draft = leftBehind(saved, def([shape("a"), shape("unwanted")]), { changeSeq: 4 });
    await store.write(draft);

    // The page's "leave without saving": remove everything written up to the current change.
    await store.remove(draftKey(SCOPE, "bp1", draft.sessionId), 4);

    expect((await load(store, saved)).restore).toBeUndefined();
  });

  it("keeps edits made after the discard, and drops a write still in flight from before it", async () => {
    const store = newStore();
    const saved = def([shape("a")]);
    const draft = leftBehind(saved, def([shape("a"), shape("unwanted")]), { changeSeq: 4 });
    await store.remove(draftKey(SCOPE, "bp1", draft.sessionId), 4); // the user left without saving

    expect(await store.write(draft)).toBe(false); // a write from before the discard lands late
    expect(
      await store.write({ ...draft, changeSeq: 5, definition: def([shape("a"), shape("later")]) })
    ).toBe(true);

    const result = await load(store, saved);
    expect(ids(result.definition)).toEqual(["a", "later"]);
  });
});
