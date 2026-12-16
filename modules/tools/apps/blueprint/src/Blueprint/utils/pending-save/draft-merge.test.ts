import type { BlueprintDefinition } from "@/Blueprint/typings";
import { buildDraftBase, indexFields } from "@/Blueprint/utils/pending-save/draft-base";
import {
  applyConflictChoices,
  mergeDraftOntoServer,
  mergeDraftsOntoServer,
} from "@/Blueprint/utils/pending-save/draft-merge";
import type { PendingSaveDraft } from "@/Blueprint/utils/pending-save/draft-store";
import type { OrnateShapeObject } from "@/ornate/ornate";
import { describe, expect, it } from "vitest";

const shape = (id: string, extra: Record<string, unknown> = {}): OrnateShapeObject =>
  ({ className: "Rect", attrs: { id, type: "RECT", x: 0, y: 0, ...extra }, children: [] }) as never;

const wrapper = (fileId: string, kids: OrnateShapeObject[]): OrnateShapeObject =>
  ({
    className: "Group",
    attrs: { id: `drawings-${fileId}`, wrapsFileId: fileId },
    children: kids,
  }) as never;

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

/** A draft written by a page that loaded `base` and then made `local`. */
const draftOf = (
  base: BlueprintDefinition | null,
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
  base: base ? buildDraftBase(base) : null,
  keepServerIds: [],
  ruleGraphTrusted: true,
  ...over,
});

const ids = (d: BlueprintDefinition) => d.ornateShapes.map((s) => String(s.attrs.id));

describe("mergeDraftOntoServer", () => {
  const base = def({ ornateShapes: [shape("a"), shape("b"), shape("c")] });

  it("re-applies the user's adds, edits and deletes on top of an unchanged server", () => {
    const local = def({ ornateShapes: [shape("a", { x: 5 }), shape("c"), shape("d")] });
    const r = mergeDraftOntoServer(base, draftOf(base, local));
    expect(ids(r.merged)).toEqual(["a", "c", "d"]);
    expect(r.merged.ornateShapes[0].attrs.x).toBe(5);
    expect(r.conflicts).toEqual([]);
    expect(r.restoredCount).toBe(3); // edit a, delete b, add d
  });

  it("keeps shapes another user added since", () => {
    const server = def({ ornateShapes: [...base.ornateShapes, shape("theirs")] });
    const local = def({ ornateShapes: [shape("a"), shape("b")] }); // user deleted c
    const r = mergeDraftOntoServer(server, draftOf(base, local));
    expect(ids(r.merged)).toEqual(["a", "b", "theirs"]);
    expect(r.conflicts).toEqual([]);
  });

  it("keeps another user's edit of a shape the user did not touch", () => {
    const server = def({ ornateShapes: [shape("a", { x: 99 }), shape("b"), shape("c")] });
    const local = def({ ornateShapes: [shape("a"), shape("b", { x: 1 }), shape("c")] });
    const r = mergeDraftOntoServer(server, draftOf(base, local));
    expect(r.merged.ornateShapes[0].attrs.x).toBe(99);
    expect(r.merged.ornateShapes[1].attrs.x).toBe(1);
    expect(r.conflicts).toEqual([]);
  });

  it("does not delete shapes another user deleted, and does not resurrect them", () => {
    const server = def({ ornateShapes: [shape("a"), shape("c")] }); // they deleted b
    const local = def({ ornateShapes: [shape("a"), shape("b"), shape("c")] }); // untouched
    const r = mergeDraftOntoServer(server, draftOf(base, local));
    expect(ids(r.merged)).toEqual(["a", "c"]);
    expect(r.nothingToRestore).toBe(true);
  });

  it("treats a partial save by the dead page as agreement, not a conflict", () => {
    const local = def({ ornateShapes: [shape("a", { x: 5 }), shape("b"), shape("c")] });
    const server = def({ ornateShapes: [shape("a", { x: 5 }), shape("b"), shape("c")] }); // already landed
    const r = mergeDraftOntoServer(server, draftOf(base, local));
    expect(r.conflicts).toEqual([]);
    expect(r.nothingToRestore).toBe(true);
  });

  it("reports a conflict when both changed the same shape differently, user's version first", () => {
    const server = def({ ornateShapes: [shape("a", { x: 7 }), shape("b"), shape("c")] });
    const local = def({ ornateShapes: [shape("a", { x: 5 }), shape("b"), shape("c")] });
    const draft = draftOf(base, local);
    const r = mergeDraftOntoServer(server, draft);
    expect(r.conflicts.map((c) => c.key)).toEqual(["s:a"]);
    expect(r.merged.ornateShapes[0].attrs.x).toBe(5);

    const lost = applyConflictChoices(server, [draft], r.conflicts, new Set());
    expect(lost.merged.ornateShapes[0].attrs.x).toBe(7);
    const kept = applyConflictChoices(server, [draft], r.conflicts, new Set(["s:a"]));
    expect(kept.merged.ornateShapes[0].attrs.x).toBe(5);
  });

  it("conflicts when the user deleted a shape someone else edited", () => {
    const server = def({ ornateShapes: [shape("a"), shape("b", { x: 3 }), shape("c")] });
    const local = def({ ornateShapes: [shape("a"), shape("c")] });
    const r = mergeDraftOntoServer(server, draftOf(base, local));
    expect(r.conflicts.map((c) => c.key)).toEqual(["s:b"]);
    expect(ids(r.merged)).toEqual(["a", "c"]);
  });

  it("always takes the server's version of ids the draft could not capture", () => {
    const local = def({ ornateShapes: [shape("a"), shape("c")] }); // b could not be exported
    const r = mergeDraftOntoServer(base, draftOf(base, local, { keepServerIds: ["b"] }));
    expect(ids(r.merged)).toEqual(["a", "c", "b"]);
  });

  it("restores an emptied canvas as a valid state", () => {
    const r = mergeDraftOntoServer(base, draftOf(base, def({ ornateShapes: [] })));
    expect(r.merged.ornateShapes).toEqual([]);
    expect(r.restoredCount).toBe(3);
  });

  it("merges the drawings inside a wrapper one by one", () => {
    const wBase = def({ ornateShapes: [wrapper("f1", [shape("d1")])] });
    const server = def({ ornateShapes: [wrapper("f1", [shape("d1"), shape("theirs")])] });
    const local = def({ ornateShapes: [wrapper("f1", [shape("d1"), shape("mine")])] });
    const r = mergeDraftOntoServer(server, draftOf(wBase, local));
    expect(r.conflicts).toEqual([]);
    const kids = r.merged.ornateShapes[0].children.map((c) => c.attrs.id);
    expect(kids.sort()).toEqual(["d1", "mine", "theirs"]);
  });

  it("keeps drawings others added when the user deleted the whole wrapper", () => {
    const wBase = def({ ornateShapes: [wrapper("f1", [shape("d1")])] });
    const server = def({ ornateShapes: [wrapper("f1", [shape("d1"), shape("theirs")])] });
    const r = mergeDraftOntoServer(server, draftOf(wBase, def({ ornateShapes: [] })));
    expect(r.merged.ornateShapes).toHaveLength(1);
    expect(r.merged.ornateShapes[0].children.map((c) => c.attrs.id)).toEqual(["theirs"]);
  });

  it("merges rule groups per id and keeps access fields from the server", () => {
    const rg = (id: string, name: string) => ({ id, name, rules: [] });
    const rBase = def({ ruleGroups: [rg("g1", "One")] });
    const server = def({
      ruleGroups: [rg("g1", "One"), rg("g2", "Theirs")],
      accessRights: [{ email: "z@x.com", access: "WRITE" }],
      lastOpened: 999,
    });
    const local = def({ ruleGroups: [rg("g1", "Renamed")], accessRights: [], lastOpened: 5 });
    const r = mergeDraftOntoServer(server, draftOf(rBase, local));
    expect(r.merged.ruleGroups?.map((g) => `${g.id}:${g.name}`)).toEqual([
      "g1:Renamed",
      "g2:Theirs",
    ]);
    expect(r.merged.accessRights).toEqual(server.accessRights);
    expect(r.merged.lastOpened).toBe(999);
  });

  it("takes the server's rule fields when the draft's rule graph is not trusted", () => {
    const rg = (id: string) => ({ id, name: id, rules: [] });
    const rBase = def({ ruleGroups: [rg("g1")] });
    const local = def({ ruleGroups: [] }); // looked empty only because rules had not loaded
    const r = mergeDraftOntoServer(rBase, draftOf(rBase, local, { ruleGraphTrusted: false }));
    // The server's groups, as a load gives them (order is the position).
    expect(r.merged.ruleGroups).toEqual([{ ...rg("g1"), displayOrder: 0 }]);
  });

  it("merges name changes and keeps the server's name when the user did not rename", () => {
    const server = def({ name: "Renamed by them" });
    const local = def({ ornateShapes: [shape("x")] });
    const r = mergeDraftOntoServer(server, draftOf(def(), local));
    expect(r.merged.name).toBe("Renamed by them");
    const renamed = mergeDraftOntoServer(def(), draftOf(def(), def({ name: "Mine" })));
    expect(renamed.merged.name).toBe("Mine");
  });

  it("restores a never-saved blueprint whole", () => {
    const local = def({ name: "Draft bp", ornateShapes: [shape("a"), shape("b")] });
    const placeholder = def({ name: "Untitled Blueprint" });
    const r = mergeDraftOntoServer(placeholder, draftOf(null, local), { serverIsMissing: true });
    expect(ids(r.merged)).toEqual(["a", "b"]);
    expect(r.merged.name).toBe("Draft bp");
    expect(r.merged.createdBy).toEqual(placeholder.createdBy);
  });

  it("does not restore onto a blueprint that was deleted", () => {
    const placeholder = def({ name: "Untitled Blueprint" });
    const r = mergeDraftOntoServer(placeholder, draftOf(base, base), { serverIsMissing: true });
    expect(r.discarded).toBe("server-missing");
    expect(r.merged).toBe(placeholder);
  });

  it("applies several drafts oldest first", () => {
    const d1 = draftOf(
      base,
      def({ ornateShapes: [shape("a"), shape("b"), shape("c"), shape("n1")] })
    );
    const d2 = draftOf(
      base,
      def({ ornateShapes: [shape("a"), shape("b"), shape("c"), shape("n2")] })
    );
    const r = mergeDraftsOntoServer(base, [d1, d2]);
    expect(ids(r.merged).sort()).toEqual(["a", "b", "c", "n1", "n2"]);
  });

  it("ignores key order, zIndex and undefined values when comparing", () => {
    const server = def({ ornateShapes: [shape("a", { x: 1 })] });
    const local = def({
      ornateShapes: [
        {
          className: "Rect",
          attrs: { y: 0, x: 1, id: "a", type: "RECT", zIndex: 4, junk: undefined },
          children: [],
        } as never,
      ],
    });
    const r = mergeDraftOntoServer(server, draftOf(server, local));
    expect(r.nothingToRestore).toBe(true);
  });

  it("labels non-PDF sheet conflicts for restore", () => {
    const fields = indexFields(
      def({ nonPDFFiles: [{ fileExternalId: "sheet-1", fileId: 1, x: 0, y: 0 }] })
    );
    expect(fields.nonPDFFiles[0]?.label).toBe("Sheet on blueprint");
  });
});

describe("which rule groups are on is not part of a draft", () => {
  const rule = (id: string, enabled: boolean) => ({
    id,
    type: "single",
    expression: "a > 1",
    output: {},
    enabled,
  });
  const group = (enabled: boolean) => ({
    id: "g1",
    name: "Group",
    enabled,
    rules: [rule("r1", enabled)],
  });

  it("hashes a group and a bundle the same whatever their switches say", () => {
    const off = indexFields(
      def({
        ruleGroups: [group(false)] as never,
        ruleBundles: [{ id: "b1", name: "B", ruleGroupIds: ["g1"], enabled: false }],
      })
    );
    const on = indexFields(
      def({
        ruleGroups: [group(true)] as never,
        ruleBundles: [{ id: "b1", name: "B", ruleGroupIds: ["g1"], enabled: true }],
      })
    );

    expect(on.ruleGroups[0]?.hash).toBe(off.ruleGroups[0]?.hash);
    expect(on.ruleBundles[0]?.hash).toBe(off.ruleBundles[0]?.hash);
  });

  it("still tells a changed rule from an unchanged one", () => {
    const before = indexFields(def({ ruleGroups: [group(true)] as never }));
    const edited = indexFields(
      def({
        ruleGroups: [
          { ...group(true), rules: [{ ...rule("r1", true), expression: "a > 2" }] },
        ] as never,
      })
    );

    expect(edited.ruleGroups[0]?.hash).not.toBe(before.ruleGroups[0]?.hash);
  });

  it("restores nothing when the only difference to the server is a switch", () => {
    const server = def({ ruleGroups: [group(false)] as never });
    const local = def({ ruleGroups: [group(true)] as never });

    const merged = mergeDraftOntoServer(server, draftOf(server, local));

    expect(merged.restoredCount).toBe(0);
  });
});
