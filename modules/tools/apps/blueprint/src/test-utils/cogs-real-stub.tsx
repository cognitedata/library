import { type ReactElement, type ReactNode, useState } from "react";

/**
 * Stand-in for the real Cogs (MUI based) Tooltip, for code that imports `@cognite/cogs-real`
 * directly. It follows the MUI contract the app relies on: hovering the anchor calls `onOpen`,
 * leaving calls `onClose` only while it is open, and `visible` (when set) controls visibility.
 */
export function Tooltip({
  children,
  content,
  visible,
  onOpen,
  onClose,
  className,
}: {
  children?: ReactElement | ReactNode;
  content?: ReactNode;
  visible?: boolean;
  onOpen?: (e: unknown) => void;
  onClose?: (e: unknown) => void;
  className?: string;
  [key: string]: unknown;
}) {
  const [uncontrolled, setUncontrolled] = useState(false);
  const open = visible ?? uncontrolled;
  return (
    <>
      {/* biome-ignore lint/a11y/useKeyWithMouseEvents: test stand-in */}
      <span
        className="cogs-tooltip__anchor-el"
        onMouseOver={(e) => {
          setUncontrolled(true);
          onOpen?.(e);
        }}
        onMouseLeave={(e) => {
          setUncontrolled(false);
          if (open) onClose?.(e);
        }}
      >
        {children}
      </span>
      {open ? (
        <div role="tooltip" className={className}>
          {content}
        </div>
      ) : null}
    </>
  );
}
