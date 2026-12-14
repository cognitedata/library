import { Button, Flex } from "@cognite/cogs.js";
import { styled } from "styled-components";

export const FilterButton = styled(Button)`
  border-radius: 4px !important;
  height: 20px;
`;

export const FilterButtonsWrapper = styled(Flex)`
  margin-left: 16px;
  margin-bottom: 16px;
`;

export const SidebarMenuRow = styled(Flex)`
  width: 100%;
  min-width: 0;
  align-items: center;
  justify-content: flex-start !important;
  gap: 8px;

  .cogs-icon {
    flex-shrink: 0;
  }
`;

export const SidebarMenuText = styled.span`
  flex: 1 1 auto;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  font-size: 14px;
  line-height: 20px;
  font-weight: 400;
`;

export const SidebarMenuTextWrap = styled.span`
  flex: 1 1 auto;
  min-width: 0;
  white-space: normal;
  overflow-wrap: anywhere;
  word-break: break-word;
`;

export const SidebarWrapper = styled.aside`
  width: var(--blueprint-sidebar-width, 280px);
  flex: 0 0 var(--blueprint-sidebar-width, 280px);
  background: white;
  border-right: 1px solid rgb(243 244 246);
  position: relative;
  z-index: 9;
  height: 100%;
  display: flex;
  flex-direction: column;
  min-height: 0;
`;

export const SidebarToggleBar = styled.div`
  display: flex;
  flex-shrink: 0;
  justify-content: flex-end;
  padding: 4px 4px 0;
`;

export const SidebarTabBar = styled.div`
  display: flex;
  flex-shrink: 0;
  border-bottom: 1px solid rgb(229 231 235);
  background: white;
`;

export const SidebarInnerContent = styled.div<{
  $scroll?: "auto" | "hidden";
  $hidden?: boolean;
}>`
  flex: 1;
  min-height: 0;
  overflow-y: ${({ $scroll = "auto" }) => $scroll};
  overflow-x: hidden;
  position: relative;
  display: ${({ $hidden }) => ($hidden ? "none" : "flex")};
  flex-direction: column;
`;

/**
 * Holds a tab and its tooltip. The tooltip wraps its child in an inline anchor span, so the slot
 * (not the button) is the flex item of the tab bar: the open tab grows, the others fit their icon.
 */
export const SidebarTabSlot = styled.div<{ $active: boolean }>`
  display: flex;
  min-width: 0;
  flex: ${({ $active }) => ($active ? "1 1 0%" : "0 0 auto")};

  > .cogs-tooltip__anchor-el {
    display: flex;
    flex: 1 1 auto;
    min-width: 0;
  }
`;
