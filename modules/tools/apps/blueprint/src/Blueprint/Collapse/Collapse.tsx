import { navigatorListItemStyle } from "@/Blueprint/Navigator/NavigatorListItem";
import { Menu } from "@cognite/cogs.js";
import { useState } from "react";

import { CollapseHeaderRow, CollapsibleContent, StyledCollapseIcon } from "./elements";
import type { CollapseProps } from "./types";

export const Collapse: React.FC<React.PropsWithChildren<CollapseProps>> = ({
  header,
  children,
  onClick,
  shouldHideCollapseIcon,
}) => {
  const [isCollapsed, setIsCollapsed] = useState(true);
  return (
    <>
      <Menu.Item onClick={onClick} style={navigatorListItemStyle}>
        <CollapseHeaderRow>
          {header}
          {!shouldHideCollapseIcon && (
            <StyledCollapseIcon
              onClick={(e) => {
                e.stopPropagation();
                setIsCollapsed((prev) => !prev);
              }}
              $isCollapsed={isCollapsed}
              type="ChevronDown"
            />
          )}
        </CollapseHeaderRow>
      </Menu.Item>
      <CollapsibleContent
        className={isCollapsed ? "collapsed" : "expanded"}
        aria-expanded={isCollapsed}
      >
        {!isCollapsed ? children : null}
      </CollapsibleContent>
    </>
  );
};
