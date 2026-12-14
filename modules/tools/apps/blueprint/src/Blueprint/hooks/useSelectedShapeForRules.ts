import type { SelectedShapeForRules } from "@/Blueprint/RuleGroupDrawer/RuleGroupDrawer";
import { useBlueprintContext } from "@/Blueprint/providers/BlueprintContextProvider";
import { selectedShapesAtom } from "@/ornate/state";
import type Konva from "konva";
import { useEffect, useMemo, useState } from "react";
import { useRecoilValue } from "recoil";

function shapeFromNode(n: Konva.Node): SelectedShapeForRules {
  const assetExternalId = n.getAttr("coreAssetExternalId") as string | undefined;
  const tsExternalId = n.getAttr("coreTimeseriesExternalId") as string | undefined;
  const fileExternalId = n.getAttr("coreFileExternalId") as string | undefined;
  const hasAsset = Boolean(assetExternalId);
  const hasTs = Boolean(tsExternalId);
  const hasFile = Boolean(fileExternalId);
  const linkedResourceCount = Number(hasAsset) + Number(hasTs) + Number(hasFile);
  const instanceType = hasAsset ? "Asset" : hasTs ? "Time Series" : hasFile ? "File" : undefined;
  const resourceType = hasAsset
    ? ("asset" as const)
    : hasTs
      ? ("timeseries" as const)
      : hasFile
        ? ("file" as const)
        : undefined;
  const resourceExternalId = hasAsset
    ? assetExternalId
    : hasTs
      ? tsExternalId
      : hasFile
        ? fileExternalId
        : undefined;
  return {
    id: n.id(),
    instanceType,
    overlapGroupSize: n.getAttr("overlapGroupSize") ?? 1,
    linkedResourceCount,
    resourceType,
    resourceExternalId,
  };
}

/**
 * Canvas selection for rule scope ("This tag"). Prefer Recoil atom; fall back to
 * transformer nodes when the atom is empty (e.g. Rules tab active while shape is
 * selected on canvas).
 */
export function useSelectedShapeForRules(): SelectedShapeForRules | undefined {
  const { ornateViewer } = useBlueprintContext();
  const atomNodes = useRecoilValue(selectedShapesAtom);
  const [transformerRevision, setTransformerRevision] = useState(0);

  useEffect(() => {
    const ornate = ornateViewer?.current;
    if (!ornate) return;
    const sync = () => setTransformerRevision((n) => n + 1);
    sync();
    ornate.transformer.on("nodes-update", sync);
    return () => {
      ornate.transformer.off("nodes-update", sync);
    };
  }, [ornateViewer]);

  return useMemo(() => {
    void transformerRevision;
    const atomNode = atomNodes[0];
    if (atomNode) return shapeFromNode(atomNode);
    const transformerNode = ornateViewer?.current?.transformer.nodes()[0];
    if (transformerNode) return shapeFromNode(transformerNode);
    return undefined;
  }, [atomNodes, ornateViewer, transformerRevision]);
}
