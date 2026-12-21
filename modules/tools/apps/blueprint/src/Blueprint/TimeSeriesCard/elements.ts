import { FloatingCardWrapper } from "@/Blueprint/AssetCard/elements";
import { LAYERS } from "@/utils/layers";
import styled from "styled-components";

export const TimeSeriesCardWrapper = styled(FloatingCardWrapper).attrs<{
  $x: number;
  $y: number;
  $maxHeight?: number | string;
}>((props) => ({
  $width: 380,
  $overflow: "hidden" as const,
  $maxHeight: props.$maxHeight != null ? props.$maxHeight : "min(620px, calc(100% - 16px))",
}))``;

export const TimeSeriesConnectorOverlay = styled.div`
  position: absolute;
  top: 0;
  left: 0;
  width: 100%;
  height: 100%;
  pointer-events: none;
  overflow: hidden;
  /* Just under its card. */
  z-index: ${LAYERS.card - 1};
`;

export {
  CardHeader,
  CardHeaderActions,
  CardHeaderBottomRow,
  CardHeaderClose,
  CardHeaderTopRow,
  CardTitle,
  SectionTitle,
} from "@/Blueprint/AssetCard/elements";

export const CardContent = styled.div`
  position: relative;
  z-index: 1;
  display: flex;
  flex-direction: column;
  gap: 12px;
  padding: 8px 14px 14px;
  overflow-y: auto;
  overflow-x: hidden;
  min-height: 0;
  flex: 1 1 auto;
`;

export const DescriptionBlock = styled.div`
  font-size: 13px;
  line-height: 1.4;
  color: var(--cogs-text-secondary);
`;

export const LastUpdated = styled.span`
  font-size: 12px;
  line-height: 1.3;
  color: var(--cogs-text-tertiary);
`;

export const SparklinePanel = styled.div`
  border-radius: 6px;
  background: var(--cogs-greyscale-grey0);
  border: 1px solid var(--cogs-greyscale-grey2);
  padding: 6px;
  min-height: 260px;
`;

export const PeriodRow = styled.div`
  display: flex;
  flex-wrap: wrap;
  gap: 4px;
  margin-bottom: 6px;

  .timeseries-period-btn,
  .timeseries-period-btn button {
    font-size: 11px;
    line-height: 1.2;
    min-height: 24px;
    padding: 2px 8px;
  }
`;

export const RulesSection = styled.div`
  display: flex;
  flex-direction: column;
  gap: 8px;
`;

export const RuleSummaryRow = styled.div`
  display: flex;
  align-items: center;
  gap: 10px;
  font-size: 12px;
  color: var(--cogs-text-primary);
`;

export const RuleColorSwatch = styled.span<{ $color: string }>`
  width: 12px;
  height: 12px;
  border-radius: 2px;
  flex-shrink: 0;
  background: ${(p) => p.$color};
  border: 1px solid var(--cogs-greyscale-grey3);
`;
