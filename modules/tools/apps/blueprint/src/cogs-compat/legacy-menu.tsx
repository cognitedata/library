import { Menu as CogsMenu } from "@cognite/cogs-real";
import type { ComponentProps, ReactNode } from "react";
import { DISABLED_REASON_DELAY_MS } from "./disabled-reason";
import { resolveIconElement } from "./icon-map";
import { Tooltip } from "./legacy-tooltip";

// Capture the originals BEFORE Object.assign mutates CogsMenu below.
// Without this, LegacyMenuItem would call CogsMenu.Item which IS LegacyMenuItem
// after the mutation — infinite render loop.
const OriginalMenuItem = CogsMenu.Item;
const OriginalSubmenu = CogsMenu.Submenu;

/**
 * A disabled row with its reason in a tooltip. The row stays a real disabled element (no click, no
 * key, no submenu); the browser still sends hover to the wrapper, which carries the tooltip. The
 * tooltip lets the pointer through, so moving over it never counts as a click outside the menu.
 */
function withDisabledReason(reason: string | null | undefined, row: ReactNode) {
  if (!reason) return row;
  return (
    <Tooltip
      content={reason}
      placement="right"
      enterDelay={DISABLED_REASON_DELAY_MS}
      interactive={false}
    >
      <span className="block w-full" data-disabled-reason={reason}>
        {row}
      </span>
    </Tooltip>
  );
}

function MenuDivider() {
  return <hr className="cogs-menu-divider" />;
}

type LegacyMenuItemProps = ComponentProps<typeof OriginalMenuItem> & {
  appendIcon?: string;
  prependIcon?: string;
  /** Disables the row and says why, in a quick tooltip (never a native `title`). */
  disabledReason?: string | null;
};

function LegacyMenuItem({
  appendIcon,
  prependIcon,
  icon,
  iconPlacement,
  disabledReason,
  disabled,
  ...rest
}: LegacyMenuItemProps) {
  let resolvedIcon = icon;
  let resolvedPlacement = iconPlacement;

  if (typeof appendIcon === "string") {
    resolvedIcon = resolveIconElement(appendIcon);
    resolvedPlacement = "right";
  } else if (typeof prependIcon === "string") {
    resolvedIcon = resolveIconElement(prependIcon);
    resolvedPlacement = "left";
  } else if (typeof icon === "string") {
    resolvedIcon = resolveIconElement(icon);
  }

  return withDisabledReason(
    disabledReason,
    <OriginalMenuItem
      {...rest}
      disabled={Boolean(disabled || disabledReason)}
      aria-disabled={disabled || disabledReason ? true : undefined}
      icon={resolvedIcon}
      iconPlacement={resolvedPlacement}
    />
  );
}

type LegacySubmenuProps = ComponentProps<typeof OriginalSubmenu> & {
  /** Disables the row (its submenu never opens) and says why, in a quick tooltip. */
  disabledReason?: string | null;
};

function LegacySubmenu({ disabledReason, disabled, ...rest }: LegacySubmenuProps) {
  return withDisabledReason(
    disabledReason,
    <OriginalSubmenu {...rest} disabled={Boolean(disabled || disabledReason)} />
  );
}

export const Menu = Object.assign(CogsMenu, {
  Item: LegacyMenuItem,
  Divider: MenuDivider,
  Header: CogsMenu.Header,
  Footer: CogsMenu.Footer,
  Submenu: LegacySubmenu,
  Section: CogsMenu.Section,
});
