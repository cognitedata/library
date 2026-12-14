import type { CogniteOrnate } from "@/ornate";
import Konva from "konva";

import { truthy } from "./typeUtils";

export const getShapeFileOverlap = (shapeId: string, ornateViewer?: CogniteOrnate) => {
  if (!ornateViewer) return null;
  const shape = ornateViewer.stage.findOne(`#${shapeId}`);
  const drawings = Object.values(ornateViewer.layers).flatMap((layer) =>
    layer.children?.filter((c) => !c.attrs.preventSerialize)
  );

  const intersectingFiles = drawings
    .filter((shp) => {
      const shapeRect = shp?.getClientRect();
      if (!shapeRect || !shape) return false;
      return Konva.Util.haveIntersection(shape.getClientRect(), shapeRect);
    })
    .filter((node) => node?.attrs.type === "FILE_URL")
    .filter(truthy);

  return intersectingFiles;
};
