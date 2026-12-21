import { LAYERS } from "@/utils/layers";
import styled from "styled-components";

export const FloatingCardWrapper = styled.div<{
  $x: number;
  $y: number;
  $width?: number;
  $maxHeight?: number | string;
  $overflow?: "visible" | "hidden";
}>`
  position: absolute;
  top: 0;
  left: 0;
  transform: translate(${(props) => props.$x}px, ${(props) => props.$y}px);
  z-index: ${LAYERS.card};
  width: ${(props) => `${props.$width ?? 320}px`};
  max-height: ${(props) =>
    props.$maxHeight == null
      ? "480px"
      : typeof props.$maxHeight === "number"
        ? `${props.$maxHeight}px`
        : props.$maxHeight};
  background: white;
  border-radius: 8px;
  box-shadow: 0 2px 16px rgba(0, 0, 0, 0.12);
  border: 1px solid var(--cogs-greyscale-grey3);
  display: flex;
  flex-direction: column;
  overflow: ${(props) => props.$overflow ?? "visible"};
  outline: none;
  -webkit-user-select: text;
  user-select: text;
`;

export const AssetCardWrapper = FloatingCardWrapper;

export const CardHeader = styled.div`
  position: relative;
  z-index: 10;
  padding: 16px 16px 12px 16px;
  display: flex;
  flex-direction: column;
  gap: 8px;
  border-bottom: 1px solid var(--cogs-greyscale-grey3);
  background: var(--cogs-greyscale-grey0);
  cursor: grab;
  touch-action: none;
  -webkit-user-select: none;
  user-select: none;

  &:active {
    cursor: grabbing;
  }
`;

export const CardHeaderTopRow = styled.div`
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  min-width: 0;
`;

export const CardHeaderBottomRow = styled.div`
  display: flex;
  align-items: center;
  justify-content: flex-start;
  flex-wrap: nowrap;
  gap: 2px;
  min-width: 0;
  max-width: 100%;
  overflow: hidden;
  cursor: default;
  position: relative;
  z-index: 1;
  margin-left: -8px;
`;

export const CardHeaderActions = CardHeaderBottomRow;

export const CardTitle = styled.span.attrs<{
  "data-card-title"?: string;
}>({
  "data-card-title": "",
})`
  font-size: 18px;
  font-weight: 600;
  line-height: 1.3;
  color: var(--cogs-text-primary);
  overflow: hidden;
  display: -webkit-box;
  -webkit-line-clamp: 2;
  -webkit-box-orient: vertical;
  word-break: break-word;
  flex: 1;
  min-width: 0;
  -webkit-user-select: text;
  user-select: text;
  cursor: text;
  touch-action: auto;
`;

export const CardHeaderClose = styled.div`
  display: flex;
  align-items: center;
  justify-content: center;
  flex-shrink: 0;
  cursor: default;
`;

export const CardContent = styled.div`
  position: relative;
  z-index: 1;
  display: flex;
  flex-direction: column;
  gap: 10px;
  padding: 8px 16px 16px;
  overflow: auto;
`;

export const SectionTitle = styled.span`
  font-size: 11px;
  font-weight: 600;
  line-height: 1;
  color: var(--cogs-text-secondary);
  text-transform: uppercase;
  letter-spacing: 0.05em;
  margin-bottom: 4px;
  display: block;
`;

export const MetadataBlock = styled.div`
  padding: 12px 16px;
  border-left: 3px solid var(--cogs-interactive-primary-default, #4a67fb);
  background: var(--cogs-greyscale-grey0);
  border-radius: 2px;
  margin: 0 -16px;
  padding-left: 13px;
`;

export const MetadataSection = styled.div`
  display: flex;
  flex-direction: column;
  gap: 12px;
`;

export const MetaRow = styled.div`
  display: flex;
  flex-direction: column;
  gap: 4px;
  margin-bottom: 12px;

  &:last-child {
    margin-bottom: 0;
  }
`;

export const MetaLabel = styled.span`
  font-size: 12px;
  font-weight: 600;
  line-height: 1;
  color: var(--cogs-text-secondary);
  text-transform: uppercase;
  letter-spacing: 0.05em;
`;

export const MetaValue = styled.span<{ $empty?: boolean }>`
  font-size: 13px;
  line-height: 1.3;
  color: ${(p) => (p.$empty ? "var(--cogs-text-tertiary)" : "var(--cogs-text-primary)")};
  word-break: break-word;
`;

export const TimeSeriesSection = styled.div`
  display: flex;
  flex-direction: column;
  gap: 6px;
`;

/** Use a div (not button) so row can contain an Add control without invalid nested buttons. */
export const TimeSeriesRow = styled.div`
  cursor: pointer;
  display: flex;
  flex-direction: column;
  gap: 8px;
  padding: 12px;
  border-radius: 6px;
  border: 1px solid var(--cogs-greyscale-grey3);
  background: white;
  transition: all 0.15s ease;

  &:hover {
    background: var(--cogs-greyscale-grey0);
    border-color: var(--cogs-greyscale-grey4);
  }

  &:focus-visible {
    outline: 2px solid var(--cogs-interactive-primary-default, #4a67fb);
    outline-offset: 2px;
  }
`;

export const TimeSeriesRowHeader = styled.div`
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 12px;
  min-height: 20px;
`;

export const TimeSeriesName = styled.span`
  font-size: 13px;
  font-weight: 600;
  line-height: 1.2;
  color: var(--cogs-text-primary);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  flex: 1;
`;

export const TimeSeriesValue = styled.span`
  font-size: 13px;
  font-weight: 500;
  line-height: 1.2;
  color: var(--cogs-text-primary);
`;

export const TimeSeriesTimestamp = styled.span`
  font-size: 11px;
  line-height: 1;
  color: var(--cogs-text-tertiary);
`;

export const SparklineWrapper = styled.div`
  height: 70px;
  border-radius: 4px;
  background: var(--cogs-greyscale-grey0);
  border: 1px solid var(--cogs-greyscale-grey2);
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 4px;
  overflow: visible;
`;

export const EmptyState = styled.span`
  font-size: 12px;
  line-height: 1.3;
  color: var(--cogs-text-secondary);
  font-style: italic;
  padding: 4px 0;
  display: block;
`;
