import styled from "styled-components";

/**
 * Shared styling for Blueprint selection menus (add time series, add documents, restore
 * conflicts, card field picker). Styled with explicit CSS so content renders reliably inside
 * the react-modal portal.
 *
 * Hierarchy: section header (ListHeader, gray-100) > group row (GroupRow, gray-50, sticky) >
 * item row (ItemRow, white).
 */

export const ModalInner = styled.div`
  display: flex;
  flex-direction: column;
  gap: 16px;
  min-height: 200px;
  color: #374151;
  font-family: inherit;
  font-size: 13px;
`;

export const FilterBar = styled.div`
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
`;

export const SectionBlock = styled.div`
  display: flex;
  flex-direction: column;
  gap: 8px;
  flex-shrink: 0;
`;

export const SectionHeadingRow = styled.div`
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  flex-shrink: 0;
`;

export const SectionHeadingTitleRow = styled.div`
  display: flex;
  align-items: center;
  gap: 6px;
  min-width: 0;
`;

export const SectionTitle = styled.span`
  font-size: 13px;
  font-weight: 600;
  color: #374151;
`;

export const SectionMeta = styled.span`
  font-size: 12px;
  color: #9ca3af;
  flex-shrink: 0;
`;

export const InfoButton = styled.span`
  display: inline-flex;
  align-items: center;
  justify-content: center;
  color: #9ca3af;
  cursor: help;
  flex-shrink: 0;

  &:hover {
    color: #6b7280;
  }
`;

export const SearchInput = styled.input<{ $compact?: boolean }>`
  flex: 1;
  min-width: 0;
  width: 100%;
  height: ${(p) => (p.$compact ? "32px" : "36px")};
  padding: 0 ${(p) => (p.$compact ? "10px" : "12px")};
  border: 1px solid #d1d5db;
  border-radius: 6px;
  font-size: ${(p) => (p.$compact ? "12px" : "13px")};
  font-family: inherit;
  color: #374151;
  background: #fff;
  outline: none;
  box-sizing: border-box;

  &::placeholder {
    color: #9ca3af;
  }

  &:focus {
    border-color: #2563eb;
    box-shadow: 0 0 0 2px #bfdbfe;
  }
`;

export const NativeSelect = styled.select`
  min-width: 160px;
  height: 36px;
  padding: 0 12px;
  border: 1px solid #d1d5db;
  border-radius: 6px;
  font-size: 13px;
  font-family: inherit;
  color: #374151;
  background: #fff;
  outline: none;
  box-sizing: border-box;
  flex-shrink: 0;

  &:focus {
    border-color: #2563eb;
    box-shadow: 0 0 0 2px #bfdbfe;
  }

  &:disabled {
    background-color: #f3f4f6;
    color: #9ca3af;
    cursor: default;
  }
`;

export const EmptyHint = styled.p`
  margin: 0;
  font-size: 13px;
  font-style: italic;
  color: #9ca3af;
`;

export const ListCard = styled.div`
  display: flex;
  flex-direction: column;
  border-radius: 6px;
  border: 1px solid #e5e7eb;
  overflow: hidden;
  min-height: 0;
`;

export const ListHeader = styled.div`
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
  padding: 8px 12px;
  background: #f3f4f6;
  border-bottom: 1px solid #e5e7eb;
  flex-shrink: 0;
`;

/** The only scroll region in a section; the ListHeader above it stays visible. */
export const ListRows = styled.div`
  overflow-y: auto;
  max-height: 240px;
`;

export const MetaSmall = styled.span`
  font-size: 12px;
  color: #9ca3af;
  flex-shrink: 0;
`;

export const LinkButton = styled.button`
  font-size: 12px;
  color: #2563eb;
  background: none;
  border: none;
  cursor: pointer;
  padding: 0;
  font-family: inherit;
  white-space: nowrap;

  &:hover:not(:disabled) {
    color: #1d4ed8;
  }

  &:focus-visible {
    outline: 2px solid #bfdbfe;
    outline-offset: 2px;
    border-radius: 2px;
  }

  &:disabled {
    color: #9ca3af;
    cursor: default;
  }
`;

/** Collapsible group header inside ListRows (e.g. an asset with its time series). */
export const GroupRow = styled.div<{ $expanded?: boolean }>`
  position: sticky;
  top: 0;
  z-index: 1;
  display: flex;
  align-items: center;
  gap: 8px;
  min-height: 36px;
  padding: 4px 12px 4px 4px;
  background: #f9fafb;
  border-top: 1px solid #e5e7eb;
  border-bottom: ${(p) => (p.$expanded ? "1px solid #e5e7eb" : "none")};
  cursor: pointer;
  flex-shrink: 0;

  &:first-child {
    border-top: none;
  }

  &:hover {
    background: #f3f4f6;
  }
`;

export const GroupTitle = styled.div`
  display: flex;
  align-items: center;
  gap: 6px;
  min-width: 0;
  flex: 1;
`;

export const GroupIcon = styled.span`
  display: inline-flex;
  color: #6b7280;
  font-size: 14px;
  flex-shrink: 0;
`;

export const GroupName = styled.span`
  font-size: 13px;
  font-weight: 600;
  color: #374151;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
`;

export const GroupActions = styled.div`
  display: flex;
  align-items: center;
  gap: 8px;
  flex-shrink: 0;
  margin-left: 8px;
`;

export const ItemRow = styled.div<{ $checked: boolean; $disabled: boolean; $indented?: boolean }>`
  display: flex;
  align-items: center;
  gap: 10px;
  padding: 8px 12px 8px ${(p) => (p.$indented ? "40px" : "12px")};
  border-bottom: 1px solid #f3f4f6;
  background: ${(p) => (p.$disabled ? "#f9fafb" : p.$checked ? "#eff6ff" : "#ffffff")};
  color: ${(p) => (p.$disabled ? "#9ca3af" : "#374151")};
  font-size: 13px;
  min-height: 36px;
  flex-shrink: 0;
  opacity: ${(p) => (p.$disabled ? 0.6 : 1)};

  &:last-child {
    border-bottom: none;
  }
`;

export const ItemLabel = styled.label<{ $disabled?: boolean }>`
  display: flex;
  align-items: center;
  gap: 8px;
  min-width: 0;
  flex: 1;
  cursor: ${(p) => (p.$disabled ? "default" : "pointer")};
  overflow: hidden;
`;

export const ItemText = styled.div`
  min-width: 0;
  flex: 1;
  display: flex;
  flex-direction: column;
`;

export const ItemTitle = styled.span`
  min-width: 0;
  font-size: 13px;
  color: #374151;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
`;

export const ItemDescription = styled.span`
  font-size: 11px;
  color: #9ca3af;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
`;

export const ItemTrailing = styled.span`
  font-size: 11px;
  color: #9ca3af;
  flex-shrink: 0;
`;

export const Checkbox = styled.input.attrs({ type: "checkbox" })`
  width: 14px;
  height: 14px;
  flex-shrink: 0;
  margin: 0;
  cursor: pointer;
  accent-color: #2563eb;

  &:disabled {
    cursor: default;
  }
`;
