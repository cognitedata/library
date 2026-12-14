import { truncate } from "@/Blueprint/utils/truncate";
import { Icon } from "@cognite/cogs.js";

import { NavigatorListItem } from "./NavigatorListItem";
import { DEFAULT_SHAPE_NAME } from "./ShapeSelector";
import { useNavigatorShapeSelect } from "./navigatorShapeSelect";
import type { ShapeSelectorProps } from "./types";

const TRUNCATE_AMOUNT = 32;
const ICON_MUTED = "var(--cogs-text-icon--muted, #6b7280)";

export const AssetSelector = ({ shape, shapeAsset, onShapeClicked }: ShapeSelectorProps) => {
  const selectShape = useNavigatorShapeSelect(onShapeClicked);
  const displayName = String(shape.attrs?.coreAssetName || shapeAsset?.name || DEFAULT_SHAPE_NAME);
  const navLabel = truncate(displayName, TRUNCATE_AMOUNT) ?? displayName;
  const shapeId = String(shape.attrs?.id ?? "");

  return (
    <NavigatorListItem
      key={shapeId}
      label={navLabel}
      icon={<Icon type="Assets" size={16} style={{ color: ICON_MUTED, flexShrink: 0 }} />}
      onClick={() => selectShape(shapeId)}
    />
  );
};
