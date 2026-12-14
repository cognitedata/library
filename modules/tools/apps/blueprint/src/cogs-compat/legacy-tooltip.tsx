import { LAYERS } from "@/utils/layers";
import { getTooltipContainer } from "@/utils/ui";
import { Tooltip as CogsTooltip } from "@cognite/cogs-real";
import {
  type ComponentProps,
  createContext,
  useCallback,
  useContext,
  useEffect,
  useRef,
  useState,
  useSyncExternalStore,
} from "react";

import {
  hasOpenPopupTrigger,
  popupTriggersVersion,
  subscribeToPopupTriggers,
} from "./open-popup-triggers";

type LegacyTooltipProps = ComponentProps<typeof CogsTooltip> & {
  position?: ComponentProps<typeof CogsTooltip>["placement"];
  maxWidth?: number;
  /** Keep the text on one line, whatever its length (dock tooltips). */
  nowrap?: boolean;
};

/** Added to the popper (Cogs ignores `slotProps`); styled in style.css. */
const NOWRAP_CLASS = "legacy-tooltip-nowrap";
const ANCHOR_SELECTOR = ".cogs-tooltip__anchor-el";

/**
 * A class added to every tooltip below a provider. Tooltips render in their own top layer, outside
 * the component that shows them, so a style scoped by an ancestor's class would no longer reach
 * them; a provider hands that class to the tooltips themselves.
 */
export const TooltipScopeClass = createContext<string | undefined>(undefined);

const tooltipAppendTo = (): Element | null => getTooltipContainer() ?? null;

function anchorOf(event: unknown): Element | null {
  const { currentTarget, target } = (event ?? {}) as { currentTarget?: unknown; target?: unknown };
  if (currentTarget instanceof Element) {
    return currentTarget.closest(ANCHOR_SELECTOR) ?? currentTarget;
  }
  return target instanceof Element ? target.closest(ANCHOR_SELECTOR) : null;
}

/**
 * Cogs tooltip with these app-wide behaviours:
 * - it renders in the tooltip layer (`getTooltipContainer`, `LAYERS.tooltip`), above every menu,
 *   card and modal; Cogs would otherwise render it inside its anchor's parent, under any menu;
 * - it stays hidden while the menu its anchor opened is open (`open-popup-triggers`);
 * - the legacy `position` / `maxWidth` props;
 * - a click dismisses the tooltip, and it stays hidden until the pointer leaves the anchor (a
 *   button that keeps focus after a click must not bring it back).
 * A caller that passes `visible` controls it, except that an open menu still hides it.
 */
export function Tooltip({
  position,
  placement,
  maxWidth,
  nowrap,
  visible,
  onOpen,
  onClose,
  ...rest
}: LegacyTooltipProps) {
  const [open, setOpen] = useState(false);
  const dismissed = useRef(false);
  const anchor = useRef<Element | null>(null);
  const scopeClass = useContext(TooltipScopeClass);
  // Re-render when a menu opens or closes, then ask whether it is this anchor's menu.
  useSyncExternalStore(subscribeToPopupTriggers, popupTriggersVersion, popupTriggersVersion);
  const menuOpen = hasOpenPopupTrigger(anchor.current);

  useEffect(() => {
    if (!open) return undefined;
    const onMouseDown = (e: MouseEvent) => {
      dismissed.current = true;
      setOpen(false);
      const anchor = (e.target as Element | null)?.closest?.(ANCHOR_SELECTOR) ?? null;
      const onMouseOver = (over: MouseEvent) => {
        if (anchor?.contains(over.target as Node)) return;
        dismissed.current = false;
        window.removeEventListener("mouseover", onMouseOver, true);
      };
      window.addEventListener("mouseover", onMouseOver, true);
    };
    window.addEventListener("mousedown", onMouseDown, { capture: true, once: true });
    return () => window.removeEventListener("mousedown", onMouseDown, true);
  }, [open]);

  const handleOpen = useCallback(
    (e: Parameters<NonNullable<typeof onOpen>>[0]) => {
      anchor.current = anchorOf(e) ?? anchor.current;
      onOpen?.(e);
      if (!dismissed.current && !hasOpenPopupTrigger(anchor.current)) setOpen(true);
    },
    [onOpen]
  );
  const handleClose = useCallback(
    (e: Parameters<NonNullable<typeof onClose>>[0]) => {
      onClose?.(e);
      dismissed.current = false;
      setOpen(false);
    },
    [onClose]
  );

  return (
    <CogsTooltip
      appendTo={tooltipAppendTo}
      zIndex={LAYERS.tooltip}
      {...rest}
      visible={menuOpen ? false : (visible ?? open)}
      onOpen={handleOpen}
      onClose={handleClose}
      placement={placement ?? position}
      className={
        [rest.className, nowrap ? NOWRAP_CLASS : undefined, scopeClass].filter(Boolean).join(" ") ||
        undefined
      }
      slotProps={maxWidth != null ? { tooltip: { style: { maxWidth } } } : rest.slotProps}
    />
  );
}
