import { Flex } from "@cognite/cogs.js";
import styled from "styled-components";

export const SearchNavigatorWrapper = styled.div`
  display: flex;
  flex-direction: column;
  min-height: 0;
  min-width: 0;
  flex: 1 1 auto;
  overflow-x: hidden;
  overflow-y: auto;
`;

/** One navigator row per line — matches document list stacking inside CollapsibleContent. */
export const NavigatorSectionList = styled.div`
  display: flex;
  flex-direction: column;
  width: 100%;
  min-width: 0;
`;

export const SearchResultList = styled.div`
  display: flex;
  flex-direction: column;
  flex-shrink: 0;
  gap: 1px;
  min-width: 0;
  overflow-x: hidden;
  padding: 0 8px 8px;
`;

export const SearchResultTextSlot = styled.div`
  flex: 1 1 auto;
  min-width: 0;
  overflow-x: hidden;
`;

export const SearchResultTitle = styled.span`
  display: block;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  font-size: 14px;
  line-height: 20px;
`;

export const SearchResultSubtitle = styled.span`
  display: block;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  font-size: 11px;
  line-height: 14px;
  color: rgb(156 163 175);
`;

export const SearchResultMenuRow = styled(Flex)`
  width: 100%;
  min-width: 0;
  align-items: flex-start;
  justify-content: flex-start;
  gap: 8px;

  .cogs-icon {
    flex-shrink: 0;
    margin-top: 2px;
  }
`;

export const SearchResultRow = styled.div<{ $interactive?: boolean }>`
  display: block;
  width: 100%;
  min-width: 0;
  overflow-x: hidden;
  min-height: 36px;
  padding: 0;
  border: none;
  border-radius: 4px;
  background: transparent;
  cursor: ${({ $interactive }) => ($interactive ? "pointer" : "default")};
  text-align: left;
  transition: background-color 100ms ease;

  &:hover {
    background: ${({ $interactive }) => ($interactive ? "rgb(249 250 251)" : "transparent")};
  }

  &:focus-visible {
    outline: 2px solid rgb(99 102 241);
    outline-offset: -2px;
  }
`;

export const SearchResultAddSlot = styled.div`
  flex-shrink: 0;
  width: 24px;
  height: 24px;
  display: flex;
  align-items: center;
  justify-content: center;
  margin-left: auto;
`;

export const NavigatorWrapper = styled.div`
  width: 100%;
  flex: 1 1 auto;
  min-height: 0;
  display: flex;
  flex-direction: column;
  overflow: hidden;
`;
