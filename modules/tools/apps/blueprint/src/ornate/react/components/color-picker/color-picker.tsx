import { Button, Icon } from "@cognite/cogs.js";
import { useCallback } from "react";

import {
  type PRESET_COLORS,
  SWATCH_COLORS,
  defaultColor,
  isLightColor,
  toChroma,
} from "../../../utils";
import { OpacitySlider } from "../opacity-slider";

import * as S from "./elements";

type ColorPickerProps = {
  opaqueFromNone?: boolean;
  color: string;
  onColorChange: (newColor: string) => void;
  /** The swatches to offer; defaults to SWATCH_COLORS. Keep the count a multiple of 4. */
  palette?: typeof PRESET_COLORS;
  /** Adds a "None" button above the swatches that is pressed while the colour is fully transparent. */
  none?: { label: string; onSelect: () => void };
};

type ColorItemProps = {
  color: (typeof PRESET_COLORS)[number];
  selected: boolean;
  onClick: () => void;
};

const ColorItem = ({ color, selected, onClick }: ColorItemProps) => {
  const colorHex = color.hex().toLowerCase();
  return (
    <S.Swatch
      type="button"
      $color={colorHex}
      className={isLightColor(color) ? "color-selector-item light" : "color-selector-item"}
      aria-label={colorHex}
      aria-pressed={selected}
      onMouseDown={(e) => {
        e.preventDefault();
      }}
      onClick={onClick}
    >
      {selected && <Icon type="Checkmark" className="selected" />}
    </S.Swatch>
  );
};

export const ColorPicker = ({
  color = defaultColor.string(),
  onColorChange,
  opaqueFromNone,
  palette = SWATCH_COLORS,
  none,
}: ColorPickerProps) => {
  const newColor = toChroma(color);
  // toChroma gives "no colour" a yellow RGB at alpha 0; it must not read as the yellow swatch.
  const isNone = newColor.alpha() === 0;
  // "rgb" drops the alpha digits chroma's default hex() appends, so translucent picks still match.
  const selectedHex = isNone ? undefined : newColor.hex("rgb").toLowerCase();

  const onColorSelect = useCallback(
    (_: string, colorString: string) => {
      onColorChange(colorString);
    },
    [onColorChange]
  );

  return (
    <S.ColorPicker>
      {none && (
        <Button
          type="ghost"
          size="small"
          className="w-full"
          aria-label={none.label}
          aria-pressed={isNone}
          toggled={isNone}
          onClick={none.onSelect}
        >
          None
        </Button>
      )}
      <S.Swatches>
        {palette.map((c) => {
          const colorHex = c.hex().toLowerCase();
          const colorString = c.alpha(opaqueFromNone && isNone ? 1 : newColor.alpha()).string();
          return (
            <ColorItem
              key={colorHex}
              selected={selectedHex === colorHex}
              color={c}
              onClick={() => onColorSelect(colorHex, colorString)}
            />
          );
        })}
      </S.Swatches>
      <div className="px-2">
        <OpacitySlider
          $color={newColor.alpha(1).hex()}
          min={0}
          max={1}
          value={[newColor.alpha()]}
          step={0.05}
          marks={{}}
          setValue={(next) => onColorSelect(newColor.hex(), newColor.alpha(next[0]).css())}
        />
      </div>
    </S.ColorPicker>
  );
};

export default ColorPicker;
