import { DISABLED_REASON_DELAY_MS } from "@/cogs-compat/disabled-reason";
import { Tooltip } from "@cognite/cogs.js";
import type { ReactElement, ReactNode } from "react";

type DisabledReasonTooltipProps = {
  /** Why the control is disabled ("Saving…", "Locked", …). No reason, no tooltip. */
  reason?: string | false | null;
  children: ReactNode;
  className?: string;
  /**
   * When true, always render the wrapping element even if reason is falsy so the child
   * structure stays stable and does not remount on lock state changes.
   */
  alwaysRenderWrapper?: boolean;
};

/**
 * Explains why a control is disabled. A disabled button swallows pointer events, so the tooltip
 * is anchored to a wrapping span. With no `reason` the child renders untouched (no extra DOM)
 * unless `alwaysRenderWrapper` is true.
 * The reason shows quickly (`DISABLED_REASON_DELAY_MS`) and lets the pointer through, so moving
 * over it never counts as a click outside an open menu.
 * Only use it when the disabled state has a transient or external cause; leave form-validation
 * disables without one.
 */
export function DisabledReasonTooltip({
  reason,
  children,
  className,
  alwaysRenderWrapper,
}: DisabledReasonTooltipProps): ReactElement {
  if (!alwaysRenderWrapper && !reason) return <>{children}</>;

  const content = reason || "";
  const isVisible = reason ? undefined : false;

  return (
    <Tooltip
      content={content}
      visible={isVisible}
      position="bottom"
      enterDelay={DISABLED_REASON_DELAY_MS}
      interactive={false}
    >
      <span className={className ?? "inline-flex"} data-disabled-reason={reason || undefined}>
        {children}
      </span>
    </Tooltip>
  );
}
