import { getPortalContainer } from "@/utils/ui";

import { Dropdown as CogsDropdown } from "@cognite/cogs-real";
import type { ComponentProps } from "react";
import { markPopupTriggerClosed, markPopupTriggerOpen } from "./open-popup-triggers";

type LegacyDropdownProps = ComponentProps<typeof CogsDropdown>;
type TippyInstance = Parameters<NonNullable<LegacyDropdownProps["onMount"]>>[0];

/** Portal targets for COGS Dropdown — avoids popper loops inside transformed card overlays. */
function defaultDropdownAppendTo(): HTMLElement {
  return getPortalContainer() ?? document.body;
}

const stopFollowing = new WeakMap<TippyInstance, () => void>();

/**
 * Tippy only repositions when the page scrolls or resizes, so a dropdown stays behind when the
 * button it opened from moves with the canvas. While it is open, re-anchor it whenever the button's
 * screen rectangle changes.
 */
function followReference(instance: TippyInstance) {
  stopFollowing.get(instance)?.();

  const measure = () => {
    const { left, top, width, height } = instance.reference.getBoundingClientRect();
    return [left, top, width, height];
  };
  let last = measure();
  let frame = 0;

  const tick = () => {
    const next = measure();
    if (next.some((value, i) => value !== last[i])) {
      last = next;
      instance.popperInstance?.update();
    }
    frame = requestAnimationFrame(tick);
  };
  frame = requestAnimationFrame(tick);

  stopFollowing.set(instance, () => {
    cancelAnimationFrame(frame);
    stopFollowing.delete(instance);
  });
}

function stopFollowingReference(instance: TippyInstance) {
  stopFollowing.get(instance)?.();
}

export function Dropdown({
  appendTo,
  onShow,
  onMount,
  onHidden,
  onDestroy,
  ...props
}: LegacyDropdownProps) {
  return (
    <CogsDropdown
      appendTo={appendTo ?? defaultDropdownAppendTo}
      // Cogs consumes onHidden itself and calls the caller's handler from its own wrapper, so
      // composing here keeps the caller's handler running exactly once.
      onShow={(instance) => {
        // While the menu is open, the tooltip of the button that opened it stays hidden.
        markPopupTriggerOpen(instance.reference);
        return onShow?.(instance);
      }}
      onMount={(instance) => {
        followReference(instance);
        onMount?.(instance);
      }}
      onHidden={(instance) => {
        stopFollowingReference(instance);
        markPopupTriggerClosed(instance.reference);
        onHidden?.(instance);
      }}
      onDestroy={(instance) => {
        stopFollowingReference(instance);
        markPopupTriggerClosed(instance.reference);
        onDestroy?.(instance);
      }}
      {...props}
    />
  );
}
