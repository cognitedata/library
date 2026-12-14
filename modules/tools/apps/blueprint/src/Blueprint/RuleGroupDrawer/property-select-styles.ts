import type { GroupBase, StylesConfig } from "react-select";

type PropOption = { value: string; label: string };
type StyleBase = Record<string, unknown>;

/**
 * Keeps cogs/react-select property dropdowns inside the trigger width: long labels wrap
 * inside the menu instead of overflowing past the panel.
 */
export const propertySelectStyles = {
  control: (base: StyleBase) => ({
    ...base,
    minWidth: 0,
  }),
  menu: (base: StyleBase) => ({
    ...base,
    minWidth: "100%",
    maxWidth: "100%",
    overflow: "hidden",
  }),
  menuPortal: (base: StyleBase) => ({
    ...base,
    zIndex: 9999,
  }),
  menuList: (base: StyleBase) => ({
    ...base,
    maxHeight: 280,
    paddingTop: 0,
    paddingBottom: 0,
  }),
  option: (base: StyleBase) => ({
    ...base,
    whiteSpace: "normal",
    wordBreak: "break-word",
    overflowWrap: "anywhere",
  }),
} as StylesConfig<PropOption, false, GroupBase<PropOption>>;
