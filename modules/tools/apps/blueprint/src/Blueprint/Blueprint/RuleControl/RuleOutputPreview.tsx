import type { RuleOutput } from "@/Blueprint/typings/index";
import { normalizeTsCanvasFill } from "@/Blueprint/utils/rule-thresholds";
import type { CSSProperties } from "react";
import styled from "styled-components";

const RuleOutputPreviewWrapper = styled.div<{ fill?: string; stroke?: string }>`
  width: 16px;
  height: 16px;
  min-width: 16px;
  margin-right: 12px;
  background: ${(props) => props?.fill || "grey"};
  display: inline-block;
  border: 2px solid ${(props) => props.stroke || "transparent"};
`;

export const RuleOutputPreview = ({
  output,
  style,
}: {
  output?: RuleOutput;
  style?: CSSProperties;
}) => {
  return (
    <RuleOutputPreviewWrapper
      fill={normalizeTsCanvasFill(output?.fill) ?? output?.fill}
      stroke={output?.stroke}
      style={style}
    />
  );
};
