import Konva from "konva";

import type { OrnateExport } from "./ornate";
import { isFileUrlLoadInFlight } from "./shapes/file-url/file-url";

/**
 * FILE_URL groups are exported with empty children (see CogniteOrnate.export).
 * A persisted id on the main layer is not enough — PDF pixels live under `pdf-content`.
 */
export function fileUrlNodeHasPdfContent(node: Konva.Node): boolean {
  if (!(node instanceof Konva.Group)) {
    return false;
  }
  const pdfContent = node.findOne((n: Konva.Node) => n.name() === "pdf-content");
  if (!pdfContent || !(pdfContent instanceof Konva.Group)) {
    return false;
  }
  return pdfContent.findOne((n: Konva.Node) => n.getClassName() === "Image") != null;
}

export function fileUrlShapesFullyHydratedOnCanvas(
  mainLayer: Konva.Layer,
  fileUrlShapes: OrnateExport
): boolean {
  if (fileUrlShapes.length === 0) {
    return true;
  }
  return fileUrlShapes.every((shape) => {
    const id = shape.attrs?.id;
    if (typeof id !== "string" || id.length === 0) {
      return false;
    }
    const node = mainLayer.findOne(`#${id}`);
    return Boolean(node && fileUrlNodeHasPdfContent(node));
  });
}

/** True when any of `fileUrlShapes` is on the canvas with its own load still running. */
export function fileUrlShapesLoadingOnCanvas(
  mainLayer: Konva.Layer,
  fileUrlShapes: OrnateExport
): boolean {
  return fileUrlShapes.some((shape) => {
    const id = shape.attrs?.id;
    if (typeof id !== "string" || id.length === 0) return false;
    const node = mainLayer.findOne(`#${id}`);
    return Boolean(node && isFileUrlLoadInFlight(node));
  });
}
