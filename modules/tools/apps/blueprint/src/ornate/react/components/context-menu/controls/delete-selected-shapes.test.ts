import type { CogniteOrnate } from "@/ornate";
import type Konva from "konva";
import { describe, expect, it, vi } from "vitest";
import { deleteSelectedShapes, lockedItemsToDelete } from "./delete-selected-shapes";

vi.mock("@/Blueprint/Blueprint/relation-badge-canvas", () => ({
  destroyRelationBadgesForShapeNodes: vi.fn(),
}));

function mockNode(id: string, attrs: Record<string, unknown> = {}): Konva.Node {
  return {
    id: () => id,
    attrs: { id, ...attrs },
    destroy: vi.fn(),
    getParent: () => null,
  } as unknown as Konva.Node;
}

describe("deleteSelectedShapes", () => {
  it("destroys selected nodes, clears transformer, and emits save event", () => {
    const n1 = mockNode("r1", { type: "RECT" });
    const setSelectedNodes = vi.fn();
    const emitSaveEvent = vi.fn();
    const instance = {
      readOnly: false,
      stage: { find: vi.fn(() => []) },
      layers: { main: { getChildren: () => [], batchDraw: vi.fn(), draw: vi.fn() } },
      transformer: { setSelectedNodes },
      export: () => [],
      emitSaveEvent,
      history: { setAdapter: vi.fn(), commit: vi.fn(), refreshMeta: vi.fn(), barrier: vi.fn() },
    } as unknown as CogniteOrnate;

    deleteSelectedShapes([n1], instance, vi.fn());

    expect(n1.destroy).toHaveBeenCalled();
    expect(setSelectedNodes).toHaveBeenCalledWith([]);
    expect(emitSaveEvent).toHaveBeenCalled();
  });

  it("identifies locked items in selection", () => {
    const locked = mockNode("doc-1", { type: "FILE_URL", locked: true });
    const open = mockNode("r1", { type: "RECT" });
    const instance = {
      readOnly: false,
      layers: { main: { getChildren: () => [locked, open] } },
    } as unknown as CogniteOrnate;
    expect(lockedItemsToDelete([locked, open], instance).lockedSheetCount).toBe(1);
  });
});
