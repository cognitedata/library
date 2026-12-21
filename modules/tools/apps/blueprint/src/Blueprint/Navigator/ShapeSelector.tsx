import { RuleOutputPreview } from "@/Blueprint/Blueprint/RuleControl/RuleOutputPreview";

import { NavigatorShapeRow } from "./NavigatorShapeRow";
import { getGenericNavigatorShapeLabel } from "./navigatorShapeLabel";
import type { ShapeSelectorProps } from "./types";

export const DEFAULT_SHAPE_NAME = "Shape";

/** Generic canvas shapes (no linked asset or timeseries). */
export const ShapeSelector = ({ shape, shapeAsset, onShapeClicked }: ShapeSelectorProps) => {
  const displayName = shapeAsset?.name ?? getGenericNavigatorShapeLabel(shape);
  const shapeId = String(shape.attrs?.id ?? "");

  return (
    <NavigatorShapeRow
      shapeId={shapeId}
      displayName={displayName}
      icon={
        <RuleOutputPreview
          style={{ flexShrink: 0 }}
          output={{ fill: shape.attrs.fill, stroke: shape.attrs.stroke }}
        />
      }
      onShapeClicked={onShapeClicked}
    />
  );
};
