import { truncate } from "@/Blueprint/utils/truncate";
import type { ReactNode } from "react";

import { NavigatorListItem } from "./NavigatorListItem";
import { useNavigatorShapeSelect } from "./navigatorShapeSelect";

const TRUNCATE_AMOUNT = 32;

export const NAVIGATOR_ICON_MUTED = "var(--cogs-text-icon--muted, #6b7280)";

interface NavigatorShapeRowProps {
  shapeId: string;
  displayName: string;
  icon: ReactNode;
  onShapeClicked?: (id: string) => void;
}

export const NavigatorShapeRow = ({
  shapeId,
  displayName,
  icon,
  onShapeClicked,
}: NavigatorShapeRowProps) => {
  const selectShape = useNavigatorShapeSelect((id) => onShapeClicked?.(id));
  const navLabel = truncate(displayName, TRUNCATE_AMOUNT) ?? displayName;

  return (
    <NavigatorListItem
      key={shapeId}
      label={navLabel}
      icon={icon}
      onClick={() => selectShape(shapeId)}
    />
  );
};
