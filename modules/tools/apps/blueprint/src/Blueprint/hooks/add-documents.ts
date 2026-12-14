import { frameShapesInView } from "@/Blueprint/pages/frameShapesInView";
import type { AddFileResult } from "@/Blueprint/pages/useBlueprint";
import type { CogniteOrnate } from "@/ornate";
import type { FileInfo } from "@cognite/sdk";

type AddFile = (file: FileInfo, options?: { zoomOnLoad?: boolean }) => Promise<AddFileResult>;

/**
 * Adds the documents one after the other and stops at the first failure. Several documents are
 * selected and framed together once they are all on the blueprint (no card opens for a
 * multi-selection); their own zoom-to-itself on load is switched off so it can't undo that.
 * A single document keeps zooming to itself.
 */
export async function addDocumentsToBlueprint(
  files: FileInfo[],
  addFile: AddFile,
  viewer: CogniteOrnate | undefined
): Promise<number> {
  const several = files.length > 1;
  const sheetIds: string[] = [];
  let added = 0;
  for (const file of files) {
    const result = await (several ? addFile(file, { zoomOnLoad: false }) : addFile(file));
    if (!result.success) break;
    added += 1;
    if (result.shapeId) sheetIds.push(result.shapeId);
  }
  if (several && viewer && sheetIds.length > 0) {
    const nodes = sheetIds
      .map((id) => viewer.getNodeById(id, { silent: true }))
      .filter((node): node is NonNullable<typeof node> => node != null);
    // One sheet left (the rest failed) is only framed: selecting it would open its card.
    if (nodes.length > 1) viewer.transformer.setSelectedNodes(nodes as never);
    if (nodes.length > 0) frameShapesInView(viewer, sheetIds);
  }
  return added;
}
