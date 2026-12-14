import type { BlueprintDefinition } from "@/Blueprint/typings";
import type { CogniteOrnate } from "@/ornate";
import { makeBlueprintDefinition } from "@/test-utils/factories";
import type Konva from "konva";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { deleteSelectedShapes, lockedItemsToDelete } from "./delete-selected-shapes";

// Canvas badge collaborator; stubbed so test can verify badge destruction without full Konva layer setup.
vi.mock("@/Blueprint/Blueprint/relation-badge-canvas", () => ({
  destroyRelationBadgesForShapeNodes: vi.fn(),
}));

function mockNode(id: string, attrs: Record<string, unknown> = {}): Konva.Node {
  return {
    id: () => id,
    attrs: { id, ...attrs },
    destroy: vi.fn(),
  } as unknown as Konva.Node;
}

function mockChild(id: string, attrs: Record<string, unknown> = {}) {
  return {
    id: () => id,
    attrs: { id, ...attrs },
    destroy: vi.fn(),
  };
}

function buildInstance(options?: {
  children?: ReturnType<typeof mockChild>[];
  stageFind?: ReturnType<typeof mockChild>[];
  exportShapes?: unknown[];
}) {
  const children = options?.children ?? [];
  const mainLayer = {
    getChildren: () => children,
    batchDraw: vi.fn(),
    draw: vi.fn(),
  };
  const stage = {
    find: vi.fn((selector: string) => {
      if (selector === ".drawing") return options?.stageFind ?? [];
      return [];
    }),
  };
  const setSelectedNodes = vi.fn();
  const emitSaveEvent = vi.fn();
  const instance = {
    stage,
    layers: { main: mainLayer },
    transformer: { setSelectedNodes },
    export: () => options?.exportShapes ?? [{ className: "Rect", attrs: { id: "r1" } }],
    emitSaveEvent,
    history: { setAdapter: vi.fn(), commit: vi.fn(), refreshMeta: vi.fn(), barrier: vi.fn() },
  } as unknown as CogniteOrnate;
  return { instance, setSelectedNodes, emitSaveEvent };
}

describe("deleteSelectedShapes", () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it("is a no-op when nodes array is empty", () => {
    const { instance } = buildInstance();
    const setBlueprint = vi.fn();
    deleteSelectedShapes([], instance, setBlueprint);
    expect(setBlueprint).not.toHaveBeenCalled();
  });

  it("destroys the rule tint decoration of a deleted time-series shape", () => {
    const ts = mockNode("ts-1");
    const tint = mockChild("ts-rule-tint-ts-1", { preventSerialize: true, decorationOf: "ts-1" });
    const otherTint = mockChild("ts-rule-tint-ts-2", {
      preventSerialize: true,
      decorationOf: "ts-2",
    });
    const { instance } = buildInstance();
    (instance.stage.find as unknown as ReturnType<typeof vi.fn>).mockImplementation(
      (selector: string | ((n: Konva.Node) => boolean)) =>
        typeof selector === "function"
          ? [tint, otherTint].filter((n) => selector(n as unknown as Konva.Node))
          : []
    );

    deleteSelectedShapes([ts], instance, vi.fn());

    expect(tint.destroy).toHaveBeenCalled();
    expect(otherTint.destroy).not.toHaveBeenCalled();
  });

  it("destroys selected node and clears shape rule groups", () => {
    const parent = mockNode("parent-1", { coreAssetExternalId: "asset-1", coreAssetSpace: "s1" });
    const { instance, setSelectedNodes, emitSaveEvent } = buildInstance({ children: [] });
    const blueprint = makeBlueprintDefinition({
      shapeRuleGroups: { "parent-1": ["g1"], "legacy-key": ["g2"] },
    });
    const setBlueprint = vi.fn(
      (updater: (prev: BlueprintDefinition | undefined) => BlueprintDefinition | undefined) =>
        updater(blueprint)
    );

    deleteSelectedShapes([parent], instance, setBlueprint);

    expect(parent.destroy).toHaveBeenCalled();
    expect(setSelectedNodes).toHaveBeenCalledWith([]);
    expect(emitSaveEvent).toHaveBeenCalled();
    const next = setBlueprint.mock.results[0]?.value as typeof blueprint;
    expect(next.shapeRuleGroups).toEqual({ "legacy-key": ["g2"] });
    expect(next.ornateShapes).toHaveLength(1);
  });

  it("cascades delete to annotation children linked by parentFileId", () => {
    const parent = mockNode("file-1");
    const annotation = mockChild("ann-1", {
      parentFileId: "file-1",
      diagramAnnotationId: "a1",
    });
    const { instance } = buildInstance({ children: [annotation] });
    const setBlueprint = vi.fn();

    const result = deleteSelectedShapes([parent], instance, setBlueprint);

    expect(parent.destroy).toHaveBeenCalled();
    expect(annotation.destroy).toHaveBeenCalled();
    expect(result.removedCount).toBe(2);
  });

  it("does not count unserialized overlays", () => {
    const parent = mockNode("file-1");
    const overlay = mockChild("badge-1", { parentFileId: "file-1", preventSerialize: true });
    const { instance } = buildInstance({ children: [overlay] });

    const result = deleteSelectedShapes([parent], instance, vi.fn());

    expect(overlay.destroy).toHaveBeenCalled();
    expect(result.removedCount).toBe(1);
  });

  it("removes a document's drawing wrapper with it and counts the drawings inside", () => {
    const file = mockNode("file-1", { type: "FILE_URL" });
    const drawings = [mockChild("rect-1"), mockChild("text-1")];
    const wrapper = {
      ...mockChild("drawings-file-1", { type: "GROUP", wrapsFileId: "file-1" }),
      find: vi.fn(() => drawings),
    };
    const other = mockChild("drawings-file-2", { type: "GROUP", wrapsFileId: "file-2" });
    const { instance } = buildInstance({ children: [wrapper, other] });
    (instance as unknown as { groups: Record<string, unknown> }).groups = {
      "file-1": wrapper,
      "file-2": other,
    };

    const result = deleteSelectedShapes([file], instance, vi.fn());

    expect(wrapper.destroy).toHaveBeenCalled();
    expect(other.destroy).not.toHaveBeenCalled();
    expect(result.removedCount).toBe(3);
    expect(Object.keys(instance.groups)).toEqual(["file-2"]);
  });

  describe("lockedItemsToDelete", () => {
    const sheetWithLockedItems = () => {
      const file = mockNode("file-1", { type: "FILE_URL" });
      const drawings = [mockChild("rect-1", { locked: true }), mockChild("text-1")];
      const wrapper = {
        ...mockChild("drawings-file-1", { type: "GROUP", wrapsFileId: "file-1" }),
        find: vi.fn((match: (node: unknown) => boolean) => drawings.filter(match)),
      };
      const box = mockChild("ann-shape-file-1", {
        type: "RECT",
        parentFileId: "file-1",
        locked: true,
      });
      const overlay = mockChild("badge-1", {
        parentFileId: "file-1",
        locked: true,
        preventSerialize: true,
      });
      const { instance } = buildInstance({ children: [wrapper, box, overlay] });
      return { file, instance };
    };

    it("counts the locked drawings and boxes a sheet takes with it", () => {
      const { file, instance } = sheetWithLockedItems();
      expect(lockedItemsToDelete([file], instance)).toEqual({
        lockedCount: 2,
        sheetCount: 1,
        lockedSheetCount: 0,
      });
    });

    it("counts nothing when no locked item is involved, or for a view-only blueprint", () => {
      const plain = mockNode("free");
      const { instance } = buildInstance();
      expect(lockedItemsToDelete([plain], instance)).toEqual({
        lockedCount: 0,
        sheetCount: 0,
        lockedSheetCount: 0,
      });
      const { file, instance: readOnly } = sheetWithLockedItems();
      (readOnly as unknown as { readOnly: boolean }).readOnly = true;
      expect(lockedItemsToDelete([file], readOnly).lockedCount).toBe(0);
    });

    it("counts a selected locked sheet, and the locked items on it once", () => {
      const { instance } = sheetWithLockedItems();
      const locked = mockNode("file-1", { type: "FILE_URL", locked: true });
      expect(lockedItemsToDelete([locked], instance)).toEqual({
        lockedCount: 2,
        sheetCount: 1,
        lockedSheetCount: 1,
      });
    });

    it("counts a selected locked item", () => {
      const { instance } = buildInstance();
      const locked = mockNode("rect-1", { type: "RECT", locked: true });
      const free = mockNode("rect-2", { type: "RECT" });
      expect(lockedItemsToDelete([locked, free], instance)).toEqual({
        lockedCount: 1,
        sheetCount: 0,
        lockedSheetCount: 0,
      });
    });
  });

  describe("deleteLocked", () => {
    it("skips a locked node by default and deletes it once the user accepted", () => {
      const locked = mockNode("rect-1", { type: "RECT", locked: true });
      const { instance } = buildInstance();
      const skipped = deleteSelectedShapes([locked], instance, vi.fn());
      expect(locked.destroy).not.toHaveBeenCalled();
      expect(skipped).toMatchObject({ removedCount: 0, skippedLocked: 1 });

      const result = deleteSelectedShapes([locked], instance, vi.fn(), { deleteLocked: true });
      expect(locked.destroy).toHaveBeenCalled();
      expect(result).toMatchObject({ removedCount: 1, skippedLocked: 0 });
    });
  });

  it("drops the rule assignments of a deleted document's annotations, in both id formats", () => {
    const doc = mockNode("file-1", { type: "FILE_URL" });
    const { instance } = buildInstance({ children: [] });
    const blueprint = makeBlueprintDefinition({
      shapeRuleGroups: {
        "ann-a-shape-file-1": ["g1"],
        "file-1-ann-b-shape-file-1": ["g1"],
        "ann-c-shape-file-2": ["g2"],
        "rect-9": ["g3"],
      },
    });
    const setBlueprint = vi.fn(
      (updater: (prev: BlueprintDefinition | undefined) => BlueprintDefinition | undefined) =>
        updater(blueprint)
    );

    deleteSelectedShapes([doc], instance, setBlueprint);

    const next = setBlueprint.mock.results[0]?.value as typeof blueprint;
    expect(next.shapeRuleGroups).toEqual({
      "ann-c-shape-file-2": ["g2"],
      "rect-9": ["g3"],
    });
  });

  it("cascades delete to children linked by parentAssetShapeId", () => {
    const parent = mockNode("asset-shape-1");
    const child = mockChild("child-1", { parentAssetShapeId: "asset-shape-1" });
    const { instance } = buildInstance({ children: [child] });
    const setBlueprint = vi.fn();

    deleteSelectedShapes([parent], instance, setBlueprint);

    expect(child.destroy).toHaveBeenCalled();
  });

  it("deletes other shapes sharing the same asset ref on stage", () => {
    const selected = mockNode("shape-a", {
      coreAssetExternalId: "pump-1",
      coreAssetSpace: "cdf_cdm",
    });
    const sibling = mockChild("shape-b", {
      coreAssetExternalId: "pump-1",
      coreAssetSpace: "cdf_cdm",
    });
    const { instance } = buildInstance({
      children: [],
      stageFind: [sibling],
    });
    const setBlueprint = vi.fn();

    deleteSelectedShapes([selected], instance, setBlueprint);

    expect(sibling.destroy).toHaveBeenCalled();
  });

  it("returns prev blueprint unchanged when prev is undefined", () => {
    const node = mockNode("n1");
    const { instance } = buildInstance();
    const setBlueprint = vi.fn(
      (updater: (prev: BlueprintDefinition | undefined) => BlueprintDefinition | undefined) =>
        updater(undefined)
    );

    deleteSelectedShapes([node], instance, setBlueprint);

    expect(setBlueprint).toHaveBeenCalled();
    expect(setBlueprint.mock.results[0]?.value).toBeUndefined();
  });

  it("deduplicates nodes with the same konva id in selection", () => {
    const node = mockNode("dup-1");
    const { instance } = buildInstance();
    const setBlueprint = vi.fn();

    deleteSelectedShapes([node, node], instance, setBlueprint);

    expect(node.destroy).toHaveBeenCalledTimes(1);
  });

  it("destroys selected node when main layer is unavailable", () => {
    const node = mockNode("solo-1");
    const setSelectedNodes = vi.fn();
    const instance = {
      stage: { find: vi.fn(() => []) },
      layers: {},
      transformer: { setSelectedNodes },
      export: () => [],
      emitSaveEvent: vi.fn(),
      history: { setAdapter: vi.fn(), commit: vi.fn(), refreshMeta: vi.fn(), barrier: vi.fn() },
    } as unknown as CogniteOrnate;
    const setBlueprint = vi.fn();

    deleteSelectedShapes([node], instance, setBlueprint);

    expect(node.destroy).toHaveBeenCalled();
    expect(setSelectedNodes).toHaveBeenCalledWith([]);
  });

  it("matches asset refs when one side has an empty space", () => {
    const sibling = mockNode("asset-sibling", {
      coreAssetExternalId: "asset-1",
      coreAssetSpace: "",
    });
    const target = mockNode("shape-1", {
      coreAssetExternalId: "asset-1",
      coreAssetSpace: "cdf_cdm",
    });
    const setSelectedNodes = vi.fn();
    const instance = {
      stage: { find: vi.fn(() => [sibling]) },
      layers: {
        main: {
          getChildren: () => [sibling],
          batchDraw: vi.fn(),
          draw: vi.fn(),
        },
      },
      transformer: { setSelectedNodes },
      export: () => [],
      emitSaveEvent: vi.fn(),
      history: { setAdapter: vi.fn(), commit: vi.fn(), refreshMeta: vi.fn(), barrier: vi.fn() },
    } as unknown as CogniteOrnate;
    const setBlueprint = vi.fn();

    deleteSelectedShapes([target], instance, setBlueprint);

    expect(sibling.destroy).toHaveBeenCalled();
    expect(setSelectedNodes).toHaveBeenCalledWith([]);
  });

  it("skips selected nodes with empty konva ids", () => {
    const emptyId = {
      id: () => "",
      attrs: { coreAssetExternalId: "asset-1" },
      destroy: vi.fn(),
    } as unknown as Konva.Node;
    const { instance } = buildInstance();
    const setBlueprint = vi.fn();

    deleteSelectedShapes([emptyId], instance, setBlueprint);

    expect(emptyId.destroy).not.toHaveBeenCalled();
    expect(setBlueprint).toHaveBeenCalled();
  });

  it("skips annotation children with blank parentFileId", () => {
    const parent = mockNode("file-parent");
    const blankParent = mockChild("ann-blank", { parentFileId: "   " });
    const { instance } = buildInstance({ children: [blankParent] });
    const setBlueprint = vi.fn();

    deleteSelectedShapes([parent], instance, setBlueprint);

    expect(blankParent.destroy).not.toHaveBeenCalled();
  });

  it("skips asset-linked siblings when asset ref is incomplete", () => {
    const selected = mockChild("shape-a", { coreAssetExternalId: "asset-1", coreAssetSpace: "" });
    const sibling = mockChild("shape-b", { coreAssetExternalId: "asset-1", coreAssetSpace: "sp" });
    const { instance } = buildInstance({ children: [selected, sibling] });
    const setBlueprint = vi.fn();

    deleteSelectedShapes([selected as unknown as Konva.Node], instance, setBlueprint);

    expect(selected.destroy).toHaveBeenCalled();
    expect(sibling.destroy).not.toHaveBeenCalled();
  });
});
