import { Overline } from "@cognite/cogs.js";

import { DisabledReasonTooltip } from "@/components/DisabledReasonTooltip";

import type { ToolNodeStyle } from "../../../tools/types";
import { SWATCH_COLORS, toChroma } from "../../../utils/colors";
import { ColorPicker } from "../color-picker/color-picker";
import { ThicknessSlider } from "../thickness-slider/thickness-slider";

import { StyleSelectorWrapper } from "./elements";
import { FontSizeInput } from "./font-size-input";

export const NO_OUTLINE_COLOR_REASON = "Choose an outline color first";

export type NodeStyle = ToolNodeStyle & {
  text?: string;
};

type StyleSelectorProps = {
  style?: NodeStyle;
  onChange?: (nextStyle: NodeStyle) => void;
  /** Side-by-side fill/stroke when "row" (default: stacked column). */
  layout?: "column" | "row";
  /** Why editing is blocked ("Locked", "View only"); the controls dim and the tooltip explains. */
  disabledReason?: string;
};

export const StyleSelector = ({
  style,
  onChange,
  layout = "column",
  disabledReason,
}: StyleSelectorProps) => {
  const handleStyleChange = (nextStyle: NodeStyle) => {
    if (onChange) {
      onChange({ ...style, ...nextStyle });
    }
  };
  const renderStyles = () => {
    const nodes = [];
    if (style?.fontSize) {
      nodes.push(
        <div key="fontSize">
          <FontSizeInput
            value={style.fontSize}
            onChange={(fontSize) => handleStyleChange({ fontSize })}
          />
        </div>
      );
    }

    if (style?.fill) {
      nodes.push(
        <div key="fill">
          <Overline level={2}>{style.textBackground !== undefined ? "Text" : "Fill"}</Overline>
          <ColorPicker
            color={style.fill}
            palette={SWATCH_COLORS}
            onColorChange={(nextColor: string) => handleStyleChange({ fill: nextColor })}
          />
        </div>
      );
    }

    for (const [prop, label] of [
      ["textBackground", "Fill"],
      ["textBorder", "Outline"],
    ] as const) {
      const color = style?.[prop];
      if (color === undefined) continue;
      nodes.push(
        <div key={prop}>
          <Overline level={2}>{label}</Overline>
          <ColorPicker
            color={color}
            opaqueFromNone
            palette={SWATCH_COLORS}
            none={{
              label: `${label}: None`,
              onSelect: () => handleStyleChange({ [prop]: "transparent" }),
            }}
            onColorChange={(nextColor) => handleStyleChange({ [prop]: nextColor })}
          />
        </div>
      );
    }

    if (style?.stroke) {
      nodes.push(
        <div key="stroke">
          <Overline level={2}>Outline</Overline>
          <ColorPicker
            color={style.stroke}
            palette={SWATCH_COLORS}
            onColorChange={(nextColor: string) => handleStyleChange({ stroke: nextColor })}
          />
        </div>
      );
    }

    const widthProp = style?.textBorderWidth !== undefined ? "textBorderWidth" : "strokeWidth";
    const thickness = style?.[widthProp];
    if (thickness !== undefined) {
      // A text frame without an outline colour has nothing for the width to apply to.
      const noTextOutline =
        widthProp === "textBorderWidth" && toChroma(style?.textBorder).alpha() === 0;
      nodes.push(
        <div key="strokeWidth">
          <Overline level={2}>Thickness</Overline>
          <DisabledReasonTooltip
            reason={noTextOutline ? NO_OUTLINE_COLOR_REASON : undefined}
            className="block w-full"
          >
            <ThicknessSlider
              color={
                noTextOutline ? "grey" : style?.textBorder || style?.stroke || style?.fill || "grey"
              }
              thickness={thickness}
              // Shapes (they have a fill) may go without outline; lines and paths may not.
              allowNone={style?.fill !== undefined}
              disabled={noTextOutline}
              onThicknessChange={(next) => handleStyleChange({ [widthProp]: next })}
            />
          </DisabledReasonTooltip>
        </div>
      );
    }

    return nodes;
  };
  return (
    <DisabledReasonTooltip reason={disabledReason} className="block">
      <StyleSelectorWrapper
        $layout={layout}
        aria-disabled={disabledReason ? true : undefined}
        className={disabledReason ? "pointer-events-none opacity-50" : undefined}
      >
        <main>{renderStyles()}</main>
      </StyleSelectorWrapper>
    </DisabledReasonTooltip>
  );
};

export default StyleSelector;
