import { useBlockingSurface } from "@/utils/blocking-surfaces";
import { Drawer as CogsDrawer } from "@cognite/cogs-real";
import type { CSSProperties, ComponentProps, ReactNode } from "react";

type LegacyDrawerProps = ComponentProps<typeof CogsDrawer> & {
  width?: number;
  footer?: ReactNode;
  onClose?: () => void;
  title?: string;
};

export function Drawer({
  width,
  footer,
  onClose,
  onCancel,
  title,
  children,
  hideFooter,
  style,
  ...rest
}: LegacyDrawerProps) {
  // Every open drawer is a blocking surface: cards hide and canvas shortcuts stop while it is up.
  useBlockingSurface(Boolean(rest.visible), "drawer");
  const hasCustomFooter = footer !== undefined;
  const drawerStyle: CSSProperties = {
    ...(style ?? {}),
    ...(width ? { width, maxWidth: width } : {}),
  };

  return (
    <CogsDrawer
      {...rest}
      title={title}
      onCancel={onCancel ?? onClose}
      hideFooter={hasCustomFooter ? true : hideFooter}
      style={drawerStyle}
    >
      {children}
      {hasCustomFooter && footer !== null ? (
        <div className="border-t border-border px-4 py-3">{footer}</div>
      ) : null}
    </CogsDrawer>
  );
}
