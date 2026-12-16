import type { CSSProperties, HTMLAttributes } from "react";
import { type IconType, resolveIconElement } from "./icon-map";

export type { IconType };

type LegacyIconProps = {
  type: IconType;
  size?: number;
  className?: string;
  style?: CSSProperties;
  onClick?: HTMLAttributes<HTMLElement>["onClick"];
};

export function Icon({ type, size, className, style, onClick }: LegacyIconProps) {
  const icon = resolveIconElement(type, { size, className, style });
  if (onClick) {
    return (
      <button
        type="button"
        onClick={onClick}
        style={{
          display: "inline-flex",
          padding: 0,
          border: "none",
          background: "transparent",
          cursor: "pointer",
        }}
      >
        {icon}
      </button>
    );
  }
  return icon ?? null;
}
