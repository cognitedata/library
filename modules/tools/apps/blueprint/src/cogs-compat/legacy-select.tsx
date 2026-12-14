import { LAYERS } from "@/utils/layers";
import { getPortalContainer } from "@/utils/ui";
import { Select as CogsSelect } from "@cognite/cogs-real";
import type { CSSProperties, ComponentProps } from "react";

type LegacySelectProps = ComponentProps<typeof CogsSelect>;

function defaultMenuPortalTarget(): HTMLElement {
  return getPortalContainer() ?? document.body;
}

function LegacySelect({ menuPortalTarget, menuPosition, styles, ...rest }: LegacySelectProps) {
  return (
    <CogsSelect
      {...rest}
      menuPortalTarget={menuPortalTarget ?? defaultMenuPortalTarget()}
      menuPosition={menuPosition ?? "fixed"}
      styles={{
        ...styles,
        menuPortal: (base: CSSProperties, state: unknown) => {
          const fromProps = styles?.menuPortal;
          const merged =
            typeof fromProps === "function" ? fromProps(base, state) : { ...base, ...fromProps };
          return { ...merged, zIndex: LAYERS.popup };
        },
      }}
    />
  );
}

/** Preserve COGS generic `<Select<ValueType>>` call sites. */
export const Select = LegacySelect as typeof CogsSelect;
