import { useBlueprintContext } from "@/Blueprint/providers/BlueprintContextProvider";
import type { OrnateShapeConfig } from "@/ornate/shapes";
import type { Node } from "konva/lib/Node";
import { useCallback } from "react";

export function useNavigatorShapeSelect(onShapeClicked: (shapeId: string) => void) {
  const { ornateViewer } = useBlueprintContext();

  return useCallback(
    (shapeId: string) => {
      const idStr = String(shapeId ?? "");
      if (!idStr) return;
      const viewer = ornateViewer?.current;
      const konvaNode = viewer?.getNodeById(idStr, { silent: true });
      if (konvaNode && viewer) {
        viewer.transformer.setSelectedNodes([konvaNode as Node<OrnateShapeConfig>]);
      }
      onShapeClicked(idStr);
    },
    [onShapeClicked, ornateViewer]
  );
}
