import { Flex, Icon } from "@cognite/cogs.js";
import styled from "styled-components";

// Use $isCollapsed (transient prop) to prevent it from being passed to the DOM
export const StyledCollapseIcon = styled(Icon)<{ $isCollapsed: boolean }>`
  transform: rotate(${(params) => (params.$isCollapsed ? 0 : -180)}deg);
  cursor: pointer;
  margin-left: auto;
  margin-top: 3px;
  flex-shrink: 0;
`;

export const CollapseHeaderRow = styled(Flex).attrs({
  justifyContent: "flex-start",
})`
  width: 100%;
  min-width: 0;
  align-items: center;
  gap: 8px;
`;

export const CollapsibleContent = styled.div`
  &.collapsed {
    display: none;
  }

  &.expanded {
    display: block;
  }
`;
