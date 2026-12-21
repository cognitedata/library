import { Icon } from "@cognite/cogs.js";

import { NAVIGATOR_ICON_MUTED, NavigatorShapeRow } from "./NavigatorShapeRow";
import { DEFAULT_SHAPE_NAME } from "./ShapeSelector";
import type { ShapeSelectorProps } from "./types";

export const AssetSelector = ({ shape, shapeAsset, onShapeClicked }: ShapeSelectorProps) => {
  const displayName = String(shape.attrs?.coreAssetName || shapeAsset?.name || DEFAULT_SHAPE_NAME);
  const shapeId = String(shape.attrs?.id ?? "");

  return (
    <NavigatorShapeRow
      shapeId={shapeId}
      displayName={displayName}
      icon={<Icon type="Assets" size={16} style={{ color: NAVIGATOR_ICON_MUTED, flexShrink: 0 }} />}
      onShapeClicked={onShapeClicked}
    />
  );
};
