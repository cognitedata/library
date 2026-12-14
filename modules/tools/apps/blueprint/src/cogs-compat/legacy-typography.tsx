import { Overline as CogsOverline, Heading, TextLabel } from "@cognite/cogs-real";
import type { CSSProperties, ComponentProps, ReactNode } from "react";
import { resolveIconElement } from "./icon-map";

type LegacyTitleProps = ComponentProps<typeof Heading> & {
  color?: string;
};

export function Title({ color, style, ...rest }: LegacyTitleProps) {
  const resolvedStyle: CSSProperties = {
    ...style,
    ...(color
      ? {
          color: color === "grey" ? "var(--cogs-text-icon--muted)" : color,
        }
      : {}),
  };
  return <Heading {...rest} style={resolvedStyle} />;
}

type LegacyOverlineProps = ComponentProps<typeof CogsOverline> & {
  level?: number;
};

export function Overline({ level, size, ...rest }: LegacyOverlineProps) {
  const levelToSize: Record<number, ComponentProps<typeof CogsOverline>["size"]> = {
    1: "large",
    2: "medium",
    3: "small",
  };
  const resolvedSize = size ?? (level != null ? levelToSize[level] : undefined);
  return <CogsOverline {...rest} size={resolvedSize} />;
}

type LegacyLabelProps = {
  children?: ReactNode;
  icon?: string;
  size?: string;
  className?: string;
  style?: React.CSSProperties;
  onClick?: React.MouseEventHandler<HTMLSpanElement>;
};

export function Label({
  children,
  icon,
  className,
  style,
  onClick,
  size: _size,
}: LegacyLabelProps) {
  if (typeof children === "string" && !onClick) {
    return <TextLabel text={children} className={className} style={style} />;
  }
  if (onClick) {
    return (
      <button
        type="button"
        className={className}
        style={{
          display: "inline-flex",
          alignItems: "center",
          gap: 4,
          cursor: "pointer",
          padding: 0,
          border: "none",
          background: "transparent",
          ...style,
        }}
        onClick={onClick}
      >
        {icon ? resolveIconElement(icon, { size: 14 }) : null}
        {children}
      </button>
    );
  }
  return (
    <span
      className={className}
      style={{
        display: "inline-flex",
        alignItems: "center",
        gap: 4,
        ...style,
      }}
    >
      {icon ? resolveIconElement(icon, { size: 14 }) : null}
      {children}
    </span>
  );
}
