import { truncate } from "@/Blueprint/utils/truncate";
import { Icon } from "@cognite/cogs.js";

import { NavigatorListItem } from "./NavigatorListItem";
import { useNavigatorShapeSelect } from "./navigatorShapeSelect";
import type { ShapeSelectorProps } from "./types";

const TRUNCATE_AMOUNT = 32;
const ICON_MUTED = "var(--cogs-text-icon--muted, #6b7280)";

export const TimeseriesSelector = ({ shape, onShapeClicked }: ShapeSelectorProps) => {
  const selectShape = useNavigatorShapeSelect(onShapeClicked);
  const tsExt = shape.attrs?.coreTimeseriesExternalId;
  const displayName = String(shape.attrs?.coreTimeseriesName || tsExt || "Timeseries");
  const navLabel = truncate(displayName, TRUNCATE_AMOUNT) ?? displayName;
  const shapeId = String(shape.attrs?.id ?? "");

  return (
    <NavigatorListItem
      key={shapeId}
      label={navLabel}
      icon={<Icon type="Timeseries" size={16} style={{ color: ICON_MUTED, flexShrink: 0 }} />}
      onClick={() => selectShape(shapeId)}
    />
  );
};
