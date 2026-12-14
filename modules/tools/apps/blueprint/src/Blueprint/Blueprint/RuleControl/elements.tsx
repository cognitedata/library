import styled from "styled-components";

export const RuleRow = styled.div`
  background: var(--cogs-surface--medium);
  display: flex;
  padding: 12px;
  align-items: flex-start;
  gap: 8px;
  min-width: 0;

  > div:last-child {
    flex: 1;
    min-width: 0;
    overflow-wrap: anywhere;
  }

  .rule-name {
    color: var(--cogs-text-icon--muted);
    font-size: 12px;
    line-height: 1.25;
    display: -webkit-box;
    -webkit-line-clamp: 2;
    -webkit-box-orient: vertical;
    -webkit-box-pack: start;
    overflow: hidden;
    text-overflow: ellipsis;
    overflow-wrap: break-word;
    word-break: break-word;
    white-space: normal;
  }
`;
