import { Button, Menu, Tooltip } from "@cognite/cogs.js";
import type { ReactNode } from "react";

import { DISABLED_REASON_DELAY_MS } from "@/cogs-compat/disabled-reason";
import type { ActionAvailability } from "@/ornate/actions/availability";
import { ACTION_UI, type UiAction, getActionTooltip } from "@/ornate/actions/ui-meta";
import { getShortcutDisplay } from "@/ornate/shortcuts/registry";

/**
 * Shared building blocks for canvas actions. Every toolbar button and menu item is built from
 * these, so the same action always has the same icon, name, shortcut text and disabled reason.
 */

type ActionIconButtonProps = {
  action: UiAction;
  availability?: ActionAvailability;
  onClick: () => void;
  /** Visually pressed (e.g. Lock while the document is locked). */
  pressed?: boolean;
  /** Overrides the icon (the action's own icon by default). */
  icon?: string;
  destructive?: boolean;
  /** Replaces the default tooltip text (e.g. when the name depends on state). */
  tooltip?: string;
  /** Where the tooltip opens (bottom by default). */
  tooltipPosition?: "bottom" | "right" | "left" | "top";
  /** Keep the tooltip on one line. */
  nowrap?: boolean;
};

/** Small ghost icon button with a "Name (shortcut)" tooltip and a matching aria-label. */
export function ActionIconButton({
  action,
  availability,
  onClick,
  pressed,
  icon,
  destructive,
  tooltip,
  tooltipPosition = "bottom",
  nowrap,
}: ActionIconButtonProps) {
  const ui = ACTION_UI[action];
  const enabled = availability?.enabled !== false;
  const type = pressed ? "primary" : destructive ? "ghost-danger" : "ghost";
  return (
    <Tooltip
      content={tooltip ?? getActionTooltip(action, availability)}
      position={tooltipPosition}
      nowrap={nowrap}
      enterDelay={enabled ? undefined : DISABLED_REASON_DELAY_MS}
      interactive={enabled ? undefined : false}
    >
      {/* A disabled button swallows pointer events, so the tooltip hangs off a wrapper. */}
      <span
        className="inline-flex flex-none"
        data-disabled-reason={enabled ? undefined : availability?.reason}
      >
        <Button
          type={type}
          icon={icon ?? ui.icon}
          className="flex-none"
          disabled={!enabled}
          aria-label={ui.name}
          aria-pressed={pressed}
          onClick={onClick}
        />
      </span>
    </Tooltip>
  );
}

type ActionMenuItemProps = {
  action: UiAction;
  availability?: ActionAvailability;
  onClick: () => void;
  /** Overrides the visible name (e.g. "Unlock" for the lock action). */
  label?: ReactNode;
  /** Danger style, for the item that removes things. */
  destructive?: boolean;
};

/** Menu row: icon, name and the shortcut on the right; disabled rows explain why on hover. */
export function ActionMenuItem({
  action,
  availability,
  onClick,
  label,
  destructive,
}: ActionMenuItemProps) {
  const ui = ACTION_UI[action];
  const enabled = availability?.enabled !== false;
  return (
    <Menu.Item
      prependIcon={ui.icon}
      disabled={!enabled}
      disabledReason={enabled ? undefined : availability?.reason}
      destructive={destructive}
      aria-label={typeof label === "string" ? label : ui.name}
      onClick={onClick}
    >
      <span className="flex w-full items-center justify-between gap-6">
        <span>{label ?? ui.name}</span>
        {ui.shortcut ? (
          <span className="text-muted-foreground">{getShortcutDisplay(ui.shortcut)}</span>
        ) : null}
      </span>
    </Menu.Item>
  );
}
