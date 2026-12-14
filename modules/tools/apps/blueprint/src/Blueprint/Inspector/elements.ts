import styled from "styled-components";

export const FileMetaRow = styled.div`
  display: flex;
  justify-content: space-between;
  align-items: baseline;
  gap: 8px;
  padding: 3px 0;
  font-size: 13px;

  .file-meta__label {
    color: #6b7280;
    white-space: nowrap;
    flex-shrink: 0;
  }

  .file-meta__value {
    color: #111827;
    text-align: right;
    word-break: break-word;
  }
`;

export const AssetRow = styled.div<{ $isActive?: boolean }>`
  background: ${(props) => (props.$isActive ? "#e0e7ff" : "#f9fafb")};
  display: flex;
  padding: 12px;
  gap: 12px;
  align-items: center;
  min-width: 0;
  cursor: pointer;
  border-radius: 6px;
  margin-bottom: 8px;
  transition: background-color 0.15s ease;

  .asset-row__content {
    flex: 1 1 auto;
    min-width: 0;
  }

  .asset-row__title {
    display: block;
    min-width: 0;
    overflow-wrap: anywhere;
    word-break: break-word;
  }

  &:hover {
    background: #f3f4f6;
  }
`;

/**
 * Holds the "Attached to" select. Cogs sizes its tooltip anchor to fit its content (outside the
 * Tailwind layers, so utility classes can't override it), which shrank the select to its label.
 */
export const AttachmentSelectSlot = styled.div`
  width: 100%;
  min-width: 0;

  .cogs-tooltip__anchor-el {
    display: block;
    width: 100%;
    min-width: 0;
  }
`;
