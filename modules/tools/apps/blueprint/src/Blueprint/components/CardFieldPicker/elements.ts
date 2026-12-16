import styled from "styled-components";

import { EmptyHint, SearchInput } from "@/Blueprint/components/SelectionList/selectionListStyles";

export const PickerPanel = styled.div`
  padding: 12px 16px;
  border-bottom: 1px solid #e5e7eb;
  background-color: #f9fafb;
  max-height: 360px;
  display: flex;
  flex-direction: column;
`;

export const PickerHeader = styled.div`
  display: flex;
  justify-content: space-between;
  align-items: center;
  margin-bottom: 8px;
`;

export const PickerHeading = styled.div`
  display: flex;
  flex-direction: column;
  gap: 2px;
  min-width: 0;
`;

export const PickerTitle = styled.div`
  font-size: 12px;
  font-weight: 600;
  color: #374151;
`;

export const PickerSubject = styled.div`
  font-size: 13px;
  font-weight: 600;
  color: var(--cogs-text-primary);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
`;

/**
 * The part above the card fields ("On the tag"): its own section, ruled off from the fields below.
 * It disappears, rule and all, when its content renders nothing (a viewer, or no tag selected).
 */
export const PickerTopSection = styled.div`
  flex: none;
  padding-bottom: 12px;
  margin-bottom: 12px;
  border-bottom: 1px solid #e5e7eb;

  &:empty {
    display: none;
  }
`;

export const PickerHint = styled.div`
  font-size: 12px;
  line-height: 1.4;
  color: #6b7280;
  margin-bottom: 8px;
`;

/**
 * The field group tabs. They must fit the narrowest card (about 250 px inside the panel) with
 * their labels whole, so each tab is as wide as its label and the spare room is shared out; no
 * counts or other text that changes while searching, so a search never moves a tab.
 */
export const PickerTabList = styled.div`
  flex: none;
  display: flex;
  gap: 2px;
  padding: 2px;
  margin-bottom: 8px;
  border-radius: 6px;
  background-color: #eceef1;
`;

export const PickerTab = styled.button`
  flex: 1 1 auto;
  width: 100%;
  padding: 4px 8px;
  border: 0;
  border-radius: 4px;
  background: transparent;
  color: #4b5563;
  font-size: 12px;
  font-weight: 500;
  line-height: 16px;
  white-space: nowrap;

  &:not(:disabled) {
    cursor: pointer;
  }

  &:not(:disabled):hover {
    color: #111827;
  }

  &[aria-selected="true"] {
    background-color: #ffffff;
    color: #111827;
    box-shadow: 0 1px 2px rgb(0 0 0 / 0.08);
  }

  &:disabled {
    color: #9ca3af;
  }

  &:focus-visible {
    outline: 2px solid #4078f0;
    outline-offset: -2px;
  }
`;

export const PickerSearch = styled(SearchInput)`
  margin-bottom: 8px;
  flex: none;
`;

export const PickerList = styled.div`
  display: flex;
  flex-direction: column;
  gap: 6px;
  overflow-y: auto;
  flex: 1;
  min-height: 0;
`;

export const PickerGroup = styled.div`
  display: flex;
  flex-direction: column;
  gap: 6px;

  & + & {
    margin-top: 6px;
  }
`;

export const PickerGroupTitle = styled.div`
  font-size: 11px;
  font-weight: 600;
  color: #6b7280;
  text-transform: uppercase;
  letter-spacing: 0.05em;
`;

export const PickerOption = styled.label<{ $disabled?: boolean }>`
  display: flex;
  align-items: center;
  gap: 8px;
  min-height: 28px;
  font-size: 12px;
  color: ${({ $disabled }) => ($disabled ? "#9ca3af" : "#374151")};
  cursor: ${({ $disabled }) => ($disabled ? "default" : "pointer")};
  white-space: nowrap;
  overflow: hidden;

  & > span {
    min-width: 0;
    overflow: hidden;
    text-overflow: ellipsis;
  }
`;

export const PickerEmpty = styled(EmptyHint)`
  font-size: 12px;
  padding: 8px 0;
`;

export const PickerError = styled.div`
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  font-size: 12px;
  color: #b91c1c;
  padding: 4px 0;
`;
