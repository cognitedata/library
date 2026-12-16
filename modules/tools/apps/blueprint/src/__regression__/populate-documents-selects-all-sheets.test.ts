import { cardTargetNode } from "@/Blueprint/Blueprint/card-selection";
import { addDocumentsToBlueprint } from "@/Blueprint/hooks/add-documents";
import type { CogniteOrnate } from "@/ornate";
import type { FileInfo } from "@cognite/sdk";
import { describe, expect, it, vi } from "vitest";

const frameShapesInView = vi.fn();
// Records which shapes the populate hook frames after adding sheets.
vi.mock("@/Blueprint/pages/frameShapesInView", () => ({
  frameShapesInView: (...args: unknown[]) => frameShapesInView(...args),
}));

const file = (n: number) => ({ id: n, externalId: `doc-${n}`, name: `doc ${n}` }) as FileInfo;

function setup() {
  const nodes = new Map<string, { id: string }>();
  const selected: { id: string }[][] = [];
  const viewer = {
    getNodeById: (id: string) => nodes.get(id),
    transformer: { setSelectedNodes: (n: { id: string }[]) => selected.push(n) },
  } as unknown as CogniteOrnate;
  const addFile = vi.fn(async (f: FileInfo, options?: { zoomOnLoad?: boolean }) => {
    const shapeId = `sheet-${f.id}`;
    nodes.set(shapeId, { id: shapeId });
    return { success: true, shapeId, zoom: options?.zoomOnLoad };
  });
  return { viewer, addFile, selected, nodes };
}

/**
 * Regression: populating documents added the sheets but selected nothing, and each sheet zoomed
 * to itself on load, so the view ended on whichever loaded last. Several documents are now all
 * selected and framed together (no card opens); a single document still zooms to itself.
 */
describe("populate documents selects and frames everything it added", () => {
  it("selects every new sheet, frames them and opens no card", async () => {
    frameShapesInView.mockClear();
    const { viewer, addFile, selected } = setup();
    const added = await addDocumentsToBlueprint([file(1), file(2), file(3)], addFile, viewer);
    expect(added).toBe(3);
    expect(selected).toHaveLength(1);
    expect(selected[0].map((n) => n.id)).toEqual(["sheet-1", "sheet-2", "sheet-3"]);
    expect(frameShapesInView).toHaveBeenCalledWith(viewer, ["sheet-1", "sheet-2", "sheet-3"]);
    expect(cardTargetNode(selected[0])).toBeUndefined();
    for (const call of addFile.mock.calls) expect(call[1]?.zoomOnLoad).toBe(false);
  });

  it("keeps a single document zooming to itself, with no selection change", async () => {
    frameShapesInView.mockClear();
    const { viewer, addFile, selected } = setup();
    await addDocumentsToBlueprint([file(1)], addFile, viewer);
    expect(addFile.mock.calls[0]).toHaveLength(1);
    expect(selected).toHaveLength(0);
    expect(frameShapesInView).not.toHaveBeenCalled();
  });

  it("stops at the first failure; one sheet added is not a multi-selection", async () => {
    frameShapesInView.mockClear();
    const { viewer, addFile, selected, nodes } = setup();
    nodes.set("sheet-1", { id: "sheet-1" });
    addFile.mockResolvedValueOnce({ success: true, shapeId: "sheet-1", zoom: false });
    addFile.mockResolvedValueOnce({ success: false } as never);
    const added = await addDocumentsToBlueprint([file(1), file(2), file(3)], addFile, viewer);
    expect(added).toBe(1);
    expect(addFile).toHaveBeenCalledTimes(2);
    expect(selected).toHaveLength(0);
    expect(frameShapesInView).toHaveBeenCalledWith(viewer, ["sheet-1"]);
  });
});
