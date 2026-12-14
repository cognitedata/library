import type { ReactNode } from "react";

/**
 * The tooltip of a disabled control whose name is not otherwise on screen: the name on top and
 * the reason muted below. Styled in style.css. Where the label is already visible (menu rows,
 * labelled buttons) use DisabledReasonTooltip, which shows the reason alone.
 */
export function tooltipWithReason(label: string, reason: string): ReactNode {
  return (
    <span className="tooltip-with-reason">
      <span className="tooltip-with-reason__name">{label}</span>
      <span className="tooltip-with-reason__reason">{reason}</span>
    </span>
  );
}
