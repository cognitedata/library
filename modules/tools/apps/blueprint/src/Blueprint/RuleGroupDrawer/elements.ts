import { Button } from "@cognite/cogs.js";
import type { CSSProperties } from "react";
import styled, { css } from "styled-components";

/** Two-line clamp for rule/bundle/group names in narrow panels; hover via title attribute. */
export const ruleNameLineClampCss = css`
  display: -webkit-box;
  -webkit-line-clamp: 2;
  -webkit-box-orient: vertical;
  -webkit-box-pack: start;
  overflow: hidden;
  text-overflow: ellipsis;
  overflow-wrap: break-word;
  word-break: break-word;
  white-space: normal;
`;

export const ruleNameLineClampStyle: CSSProperties = {
  display: "-webkit-box",
  WebkitLineClamp: 2,
  WebkitBoxOrient: "vertical",
  WebkitBoxPack: "start",
  overflow: "hidden",
  textOverflow: "ellipsis",
  overflowWrap: "break-word",
  wordBreak: "break-word",
  whiteSpace: "normal",
};

const maxZIndex = 999;

export const WorkSpaceToolsWrapper = styled.div`
  display: flex;
  flex-direction: column;
  justify-content: center;
  align-items: center;
  padding: 2px;
  position: fixed;
  left: 16px;
  bottom: 16px;
  background: #ffffff;

  box-shadow: 0px 0px 1px rgba(0, 0, 0, 0.08), 0px 1px 2px rgba(0, 0, 0, 0.08),
    0px 1px 4px rgba(0, 0, 0, 0.06);
  border-radius: 4px;
  z-index: ${maxZIndex};

  &.expanded {
    left: 386px;
  }

  &.disabled {
    opacity: 0.5;
    pointer-events: none;
  }
`;

export const ToolboxSeparator = styled.div`
  background: #d9d9d9;
  display: block;
  margin: 4px;
  height: 1px;
  overflow: hidden;
  width: 100%;
`;

export const RuleGroupHighlightWrapper = styled.div`
  &.rule-group--just-applied {
    animation: ruleGroupAppliedPulse 1.5s ease-out;
  }

  @keyframes ruleGroupAppliedPulse {
    0% {
      background-color: rgba(34, 197, 94, 0.28);
      border-radius: 8px;
    }
    100% {
      background-color: transparent;
    }
  }
`;

export const DrawerWrapper = styled.div`
  header {
    display: flex;
    justify-content: space-between;
    align-items: center;
    margin-bottom: 16px;
    
    h3 {
      font-size: 16px;
      font-weight: 600;
      color: #1f2937;
      margin: 0;
    }
  }
  .rule-set {
    padding: 12px 16px;
    display: flex;
    justify-content: space-between;
    flex-direction: column;
    background: #f9fafb;
    margin-bottom: 8px;
    border-radius: 8px;
    border: 1px solid #e5e7eb;
    transition: background-color 0.15s ease;
    
    &:hover {
      background: #f3f4f6;
    }
  }
  .rule-set--details {
    display: flex;
    align-items: flex-start;
    gap: 8px;
    min-width: 0;
  }

  .rule-expression-label {
    flex: 1;
    min-width: 0;
    line-height: 1.45;
    font-size: 13px;
    color: #374151;
    overflow-wrap: anywhere;
    word-break: break-word;
  }
  .rule-set--issue {
    display: block;
    height: auto;
    width: 100%;
    border-radius: 6px;
    margin-bottom: 8px;
    background: #fef2f2;
    color: #991b1b;
    white-space: pre-wrap;
    text-align: left;
    padding: 8px 12px;
    font-size: 13px;
  }
`;

export const SectionLabel = styled.span`
  font-size: 11px;
  font-weight: 700;
  letter-spacing: 0.06em;
  text-transform: uppercase;
  color: #6b7280;
`;

export const SectionLabelRow = styled.div`
  display: inline-flex;
  align-items: center;
  gap: 4px;
  min-width: 0;
`;

/** Info (i) icon beside section headers — hover shows Tooltip from parent. */
export const SectionInfoButton = styled.span`
  display: inline-flex;
  align-items: center;
  justify-content: center;
  flex-shrink: 0;
  line-height: 1;
  color: var(--cogs-text-color-secondary, #6b7280);
  cursor: help;
`;

export const SidebarSectionHeader = styled.div`
  display: flex;
  align-items: center;
  justify-content: space-between;
  padding: 4px 16px 0;
  margin-bottom: 10px;
  gap: 8px;
  min-height: 20px;
`;

/** Icon-only "+" button next to section headers — primary blue for discoverability. */
export const SidebarCompactNewButton = styled(Button).attrs({
  type: "primary",
  size: "small",
  icon: "Add",
})`
  && {
    min-height: 0;
    min-width: 0;
    padding: 0;
    width: 22px;
    height: 22px;
    border-radius: 50%;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    border: none;
    transition: background 0.15s, color 0.15s;

    .cogs-icon {
      width: 14px !important;
    }

    svg {
      width: 14px;
      height: 14px;
    }

    /* Hide any text children — icon only */
    font-size: 0;
  }
`;

export const BundleCardHeader = styled.div`
  display: flex;
  flex-wrap: nowrap;
  align-items: center;
  gap: 8px;
  padding: 10px 12px;
  background: #f3f4f6;
  border: 1px solid #e5e7eb;
  border-radius: 8px 8px 0 0;
  min-width: 0;
`;

/** Title up to 2 lines; shrinks before badge/actions (flex-shrink: 0). */
export const BundleCardTitle = styled.span`
  flex: 1 1 auto;
  min-width: 0;
  font-weight: 600;
  font-size: 14px;
  line-height: 1.25;
  ${ruleNameLineClampCss}
`;

export const GroupCardTitle = styled.span`
  flex: 1 1 auto;
  min-width: 0;
  font-weight: 500;
  font-size: 14px;
  line-height: 1.25;
  ${ruleNameLineClampCss}
`;

export const CardRowMeta = styled.span`
  flex-shrink: 0;
  font-size: 12px;
  opacity: 0.7;
  white-space: nowrap;
  line-height: 1.25;
`;

export const CardRowActions = styled.div`
  display: flex;
  flex-shrink: 0;
  align-items: center;
  gap: 2px;
`;

export const BundleCardBody = styled.div`
  padding: 8px 8px 12px 12px;
  border: 1px solid #e5e7eb;
  border-top: none;
  border-radius: 0 0 8px 8px;
  background: #fafafa;
`;

export const GroupCardHeader = styled.div`
  display: flex;
  flex-wrap: nowrap;
  /* Controls stay level with the group name, however tall the name and scope lines get. */
  align-items: flex-start;
  /* The name block (the first div; the chevron is a button): its first line centres on the 24px controls. */
  & > div:first-of-type {
    padding-top: 3px;
  }
  gap: 8px;
  padding: 8px 10px;
  background: #ffffff;
  border: 1px solid #e5e7eb;
  border-radius: 6px 6px 0 0;
  min-width: 0;
`;

export const GroupCardBody = styled.div`
  padding: 8px 8px 10px 14px;
  border: 1px solid #e5e7eb;
  border-top: none;
  border-radius: 0 0 6px 6px;
  background: #f9fafb;
`;

export const NestedRulesIndent = styled.div`
  display: flex;
  align-items: flex-start;
  gap: 8px;
  margin-bottom: 6px;
  padding-left: 4px;
  min-width: 0;

  /* Keep the colour swatch aligned to the first text line */
  > *:first-child {
    margin-top: 2px;
    flex-shrink: 0;
  }
`;
