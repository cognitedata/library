import { type CSSProperties, createElement } from "react";
import { resolveIconElement } from "./icon-map";

export { Divider, Flex, RangeSlider } from "@cognite/cogs-real";

export { Icon, type IconType } from "./legacy-icon";
export { Button } from "./legacy-button";
export { Modal } from "./legacy-modal";
export { Drawer } from "./legacy-drawer";
export { Input, NumberInput } from "./legacy-input";
export { Title, Overline, Label } from "./legacy-typography";
export { Tooltip } from "./legacy-tooltip";
export { Menu } from "./legacy-menu";
export { Dropdown } from "./legacy-dropdown";
export { Select } from "./legacy-select";
export { Switch } from "./legacy-switch";
export { Colors } from "./legacy-colors";
export { toast, registerCogsToastHandler } from "./toast";

type GraphicProps = {
  type: string;
  style?: CSSProperties;
  className?: string;
};

export function Graphic({ type, style, className }: GraphicProps) {
  return createElement(
    "div",
    { className, style: { display: "flex", justifyContent: "center", ...style } },
    resolveIconElement(type, { size: 48 })
  );
}
