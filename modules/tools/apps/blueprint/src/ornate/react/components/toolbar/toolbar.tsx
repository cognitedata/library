import type { IconType } from "@cognite/cogs.js";
import { Button, Icon, Tooltip } from "@cognite/cogs.js";
import type { ReactNode } from "react";

import type { ToolType } from "../../../tools";

import { SecondaryToolbar, ToolboxSeparator, WorkSpaceToolsWrapper } from "./elements";

export type OrnateToolbarProps = {
  activeTool: ToolType;
  setActiveTool: (next: ToolType) => void;
  tools?: ToolReference[];
  secondaryToolbar?: React.ReactElement | null;
  /** Renders above tool buttons in the same dock (e.g. layers). */
  leadingSlot?: ReactNode;
  /** Renders below the tool buttons in the same dock, after a separator (e.g. undo / redo). */
  trailingSlot?: ReactNode;
};

export type ToolReference = ToolType | "DIVIDER";

export const toolDisplay: Record<ToolReference, { icon: IconType; name: string } | undefined> = {
  DIVIDER: undefined,
  HAND: {
    icon: "ToolHand",
    name: "Hand",
  },
  SELECT: {
    icon: "ToolSelect",
    name: "Select",
  },
  RECT: {
    icon: "ToolRect",
    name: "Rectangle",
  },
  LINE: {
    icon: "ToolLine",
    name: "Line",
  },
  PATH: {
    icon: "ToolPath",
    name: "Path",
  },
  CIRCLE: {
    icon: "ToolCircle",
    name: "Circle",
  },
  TEXT: {
    icon: "ToolText",
    name: "Text",
  },
  STAMP: {
    icon: "Certificate",
    name: "Stamp",
  },
  LIST: {
    icon: "List",
    name: "List",
  },
};

export const Toolbar = ({
  activeTool,
  setActiveTool,
  tools,
  secondaryToolbar,
  leadingSlot,
  trailingSlot,
}: OrnateToolbarProps) => {
  const renderTools = () => {
    return (tools || []).map((tool, i) => {
      const pathKey = (tools || []).slice(0, i + 1).join("|");
      const display = toolDisplay[tool];
      if (!display || tool === "DIVIDER") {
        return <ToolboxSeparator key={`sep:${pathKey}`} />;
      }
      return (
        <Tooltip key={display.name} content={display.name} position="right" nowrap>
          <Button
            type={activeTool === tool ? "primary" : "ghost"}
            size="small"
            onClick={() => {
              setActiveTool(tool);
            }}
            aria-label={display.name}
            aria-pressed={activeTool === tool}
          >
            <Icon type={display.icon} />
          </Button>
        </Tooltip>
      );
    });
  };

  return (
    <WorkSpaceToolsWrapper className="ornate-toolbar">
      {leadingSlot}
      {leadingSlot ? <ToolboxSeparator /> : null}
      {renderTools()}
      {trailingSlot ? <ToolboxSeparator /> : null}
      {trailingSlot}
      {secondaryToolbar && <SecondaryToolbar>{secondaryToolbar}</SecondaryToolbar>}
    </WorkSpaceToolsWrapper>
  );
};
