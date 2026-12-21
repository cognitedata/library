import { Icon } from "@cognite/cogs.js";

import { NAVIGATOR_ICON_MUTED, NavigatorShapeRow } from "./NavigatorShapeRow";
import type { ShapeSelectorProps } from "./types";

export const TimeseriesSelector = ({ shape, onShapeClicked }: ShapeSelectorProps) => {
  const tsExt = shape.attrs?.coreTimeseriesExternalId;
  const displayName = String(shape.attrs?.coreTimeseriesName || tsExt || "Timeseries");
  const shapeId = String(shape.attrs?.id ?? "");

  return (
    <NavigatorShapeRow
      shapeId={shapeId}
      displayName={displayName}
      icon={
        <Icon type="Timeseries" size={16} style={{ color: NAVIGATOR_ICON_MUTED, flexShrink: 0 }} />
      }
      onShapeClicked={onShapeClicked}
    />
  );
};
