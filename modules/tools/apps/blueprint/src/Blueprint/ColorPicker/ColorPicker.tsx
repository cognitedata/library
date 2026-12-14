import { Icon } from "@cognite/cogs.js";
import { useMetrics } from "@cognite/metrics";
import Color from "color";
import { useCallback } from "react";

import { SWATCH_COLORS } from "@/ornate/utils/colors";
import { ColorPickerWrapper } from "./elements";

const defaultColor = new Color("red");

type ColorPickerProps = {
  color: string;
  onColorChange: (newColor: string) => void;
};

type ColorItemProps = {
  colorHex: string;
  selected: boolean;
  onClick: () => void;
};

const ColorItem = ({ colorHex, selected, onClick }: ColorItemProps) => (
  <button
    type="button"
    className="color-selector-item"
    aria-label={`Colour ${colorHex}`}
    aria-pressed={selected}
    style={{
      backgroundColor: colorHex,
      border: "none",
      padding: 0,
      cursor: "pointer",
    }}
    onClick={onClick}
  >
    {selected && <Icon type="Checkmark" className="selected" />}
  </button>
);

const ColorPicker = ({ color = defaultColor.string(), onColorChange }: ColorPickerProps) => {
  const metrics = useMetrics("ColorPicker");
  const newColor = new Color(color);

  const onColorSelect = useCallback(
    (colorHex: string, colorString: string) => {
      metrics.track("onBrushColorChange", { color: colorHex });
      onColorChange(colorString);
    },
    [metrics, onColorChange]
  );

  return (
    <ColorPickerWrapper>
      {SWATCH_COLORS.map((c) => {
        const colorHex = c.hex();
        const colorString = c.alpha(newColor.alpha()).string();
        return (
          <ColorItem
            key={colorHex}
            selected={newColor.hex() === colorHex}
            colorHex={colorHex}
            onClick={() => onColorSelect(colorHex, colorString)}
          />
        );
      })}
    </ColorPickerWrapper>
  );
};

export default ColorPicker;
