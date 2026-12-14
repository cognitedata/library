import { Switch as CogsSwitch } from "@cognite/cogs-real";
import type { ComponentProps } from "react";

type LegacySwitchProps = Omit<ComponentProps<typeof CogsSwitch>, "size" | "onChange"> & {
  size?: ComponentProps<typeof CogsSwitch>["size"] | "small";
  onChange?: (checked: boolean) => void;
};

export function Switch({ size, onChange, ...rest }: LegacySwitchProps) {
  const mappedSize = size === "small" ? "x-small" : size;

  return (
    <CogsSwitch
      {...rest}
      size={mappedSize}
      onChange={(event, nextValue) => {
        onChange?.(nextValue ?? event.currentTarget.checked);
      }}
    />
  );
}
