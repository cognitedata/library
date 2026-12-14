import { RuleOutputPreview } from "@/Blueprint/Blueprint/RuleControl/RuleOutputPreview";
import { truncate } from "@/Blueprint/utils/truncate";

import { NavigatorListItem } from "./NavigatorListItem";
import { getGenericNavigatorShapeLabel } from "./navigatorShapeLabel";
import { useNavigatorShapeSelect } from "./navigatorShapeSelect";
import type { ShapeSelectorProps } from "./types";

export const DEFAULT_SHAPE_NAME = "Shape";

const TRUNCATE_AMOUNT = 32;

/** Generic canvas shapes (no linked asset or timeseries). */
export const ShapeSelector = ({ shape, shapeAsset, onShapeClicked }: ShapeSelectorProps) => {
  const selectShape = useNavigatorShapeSelect(onShapeClicked);
  const displayName = shapeAsset?.name ?? getGenericNavigatorShapeLabel(shape);
  const navLabel = truncate(displayName, TRUNCATE_AMOUNT) ?? displayName;
  const shapeId = String(shape.attrs?.id ?? "");

  return (
    <NavigatorListItem
      key={shapeId}
      label={navLabel}
      icon={
        <RuleOutputPreview
          style={{ flexShrink: 0 }}
          output={{ fill: shape.attrs.fill, stroke: shape.attrs.stroke }}
        />
      }
      onClick={() => selectShape(shapeId)}
    />
  );
};
