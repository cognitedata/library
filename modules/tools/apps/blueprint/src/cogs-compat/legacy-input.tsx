import { Input as CogsInput } from "@cognite/cogs-real";
import type { ComponentProps } from "react";
import { resolveIconElement } from "./icon-map";

type LegacyInputProps = Omit<ComponentProps<typeof CogsInput>, "icon" | "variant" | "width"> & {
  icon?: string | ComponentProps<typeof CogsInput>["icon"];
  variant?: ComponentProps<typeof CogsInput>["variant"] | "default";
  width?: number;
  iconPlacement?: "left" | "right";
};

export function Input({
  icon,
  variant,
  width,
  style,
  fullWidth,
  iconPlacement: _iconPlacement,
  ...rest
}: LegacyInputProps) {
  const resolvedIcon = typeof icon === "string" ? resolveIconElement(icon) : icon;
  const resolvedVariant = variant === "default" ? "outline" : variant;

  return (
    <CogsInput
      {...rest}
      icon={resolvedIcon}
      variant={resolvedVariant}
      fullWidth={fullWidth ?? width != null}
      style={width != null ? { width, ...style } : style}
    />
  );
}

type LegacyNumberInputProps = {
  value: number;
  setValue: (value: number) => void;
  min?: number;
  max?: number;
  step?: number;
};

export function NumberInput({ value, setValue, min, max, step }: LegacyNumberInputProps) {
  return (
    <CogsInput
      type="number"
      value={value}
      min={min}
      max={max}
      step={step}
      hideSpinButtons={false}
      onChange={(event) => {
        const next = Number(event.currentTarget.value);
        if (!Number.isNaN(next)) setValue(next);
      }}
    />
  );
}
