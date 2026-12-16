declare module "react-best-gradient-color-picker" {
  import type { FC } from "react";

  export interface ColorPickerProps {
    value?: string;
    onChange?: (color: string) => void;
    width?: number;
    height?: number;
    hideControls?: boolean;
    hideColorTypeBtns?: boolean;
    hideInputType?: boolean;
    hideAdvancedSliders?: boolean;
    hideColorGuide?: boolean;
    presets?: string[];
    [key: string]: unknown;
  }

  export const ColorPicker: FC<ColorPickerProps>;
  export default ColorPicker;
}
