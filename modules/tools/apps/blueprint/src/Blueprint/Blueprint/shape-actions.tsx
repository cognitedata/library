import { Fragment, useCallback, useRef } from "react";
import type { MouseEvent, ReactNode } from "react";

import { SheetLinkMenuItem } from "@/Blueprint/Blueprint/SheetLinkControl";
import { SubmenuRowLabel } from "@/Blueprint/Blueprint/SubmenuRowLabel";
import { TagDisplaySection } from "@/Blueprint/components/TagDisplaySection/TagDisplaySection";
import { useRefreshOnSave } from "@/Blueprint/hooks/useRefreshOnSave";
import { selectionHasTag } from "@/Blueprint/utils/tag-unit";
import { tooltipWithReason } from "@/components/tooltipWithReason";
import { VIEW_ONLY_REASON, getActionAvailability } from "@/ornate/actions/availability";
import { executeToggleLock } from "@/ornate/actions/execute";
import { ACTION_UI } from "@/ornate/actions/ui-meta";
import { selectionLock } from "@/ornate/lock/selection";
import { ActionMenuItem } from "@/ornate/react/components/actions/action-ui";
import {
  ArrangeMenuItems,
  arrangeDisabledReason,
} from "@/ornate/react/components/context-menu/controls/arrange-control";
import type { ControlProps } from "@/ornate/react/components/context-menu/controls/types";
import { Button, Dropdown, Menu, Tooltip } from "@cognite/cogs.js";

import { DISABLED_REASON_DELAY_MS } from "@/cogs-compat/disabled-reason";

import { useSheetUpdateCheck } from "../updates/sheet-update-check";

/**
 * The selection actions shared by the pinned card header, the floating selection menu and the
 * right-click menu. The icon row is five fixed slots, Link · Comment · Lock · Customize · More,
 * always present and always in that order (a slot that doesn't apply is disabled with its reason),
 * and the More actions rows come from `MORE_ACTION_ORDER` (`SelectionActionRows`), so no surface
 * can list them in a different order or with different hide rules.
 */

/** Fixed row order of the More actions menu. Delete is last: it is the destructive action. */
export const MORE_ACTION_ORDER = ["sheet", "arrange", "update", "delete"] as const;
export type MoreActionId = (typeof MORE_ACTION_ORDER)[number];

type ShapeActionButtonProps = {
  label: string;
  icon: string;
  onClick?: () => void;
  /** Disables the button; the tooltip then names it and says why ("Link — Nothing linked"). */
  disabledReason?: string;
};

/**
 * Ghost icon button at the default size: every visible shape action uses this one look. A plain
 * function (not a component) so a Dropdown can take its result as the element it anchors to.
 * A slot that doesn't apply stays in place, disabled with its reason (the icon row never moves).
 */
export const shapeActionButton = ({
  label,
  icon,
  onClick,
  disabledReason,
}: ShapeActionButtonProps) => (
  <Tooltip
    content={disabledReason ? tooltipWithReason(label, disabledReason) : label}
    position="bottom"
    enterDelay={disabledReason ? DISABLED_REASON_DELAY_MS : undefined}
    interactive={disabledReason ? false : undefined}
  >
    {/* A disabled button swallows pointer events, so the tooltip hangs off a wrapper. */}
    <span className="inline-flex flex-none" data-disabled-reason={disabledReason}>
      <Button
        type="ghost"
        icon={icon}
        className="flex-none"
        aria-label={label}
        disabled={disabledReason != null}
        onClick={onClick}
      />
    </span>
  </Tooltip>
);

export type SelectionActionRowsProps = ControlProps & {
  /** May the user attach the shape to a sheet. */
  canEdit: boolean;
  /** Show Arrange and Lock (hidden for viewers). */
  showEditActions: boolean;
  canDelete?: boolean;
  /** The app's single delete path (closes cards, offers Undo). */
  onDelete?: (nodes: ControlProps["nodes"]) => void;
  /** Called after a leaf action ran, for menus that must close themselves (right-click). */
  onDone?: () => void;
};

type RowProps = ControlProps & { onDone?: () => void };

/** Lock / Unlock as a menu row: the right-click menu's counterpart of the Lock icon slot. */
export const LockMenuItem: React.FC<RowProps> = ({ nodes, instance, onDone }) => {
  useRefreshOnSave(instance);
  const { unlock: isLocked, reason: lockReason } = selectionLock(instance, nodes);
  const reason = instance.readOnly ? VIEW_ONLY_REASON : lockReason;
  return (
    <ActionMenuItem
      action={isLocked ? "unlock" : "lock"}
      availability={reason ? { enabled: false, reason } : { enabled: true }}
      onClick={() => {
        executeToggleLock(instance, nodes);
        onDone?.();
      }}
    />
  );
};

const ArrangeSubmenu: React.FC<RowProps> = ({ nodes, instance, onDone }) => {
  const ui = ACTION_UI.arrange;
  // Nothing in the submenu could run: the row says why instead of opening.
  const reason = arrangeDisabledReason(nodes, instance);
  return (
    <Menu.Submenu
      disabledReason={reason}
      content={
        <Menu onMouseDown={(e) => e.preventDefault()}>
          <ArrangeMenuItems nodes={nodes} instance={instance} onDone={onDone} />
        </Menu>
      }
    >
      <SubmenuRowLabel icon={ui.icon}>{ui.name}</SubmenuRowLabel>
    </Menu.Submenu>
  );
};

const CheckSheetMenuItem: React.FC<{
  sheetId: string;
  checkSheet: (sheetId: string) => void;
  onDone?: () => void;
}> = ({ sheetId, checkSheet, onDone }) => (
  <Menu.Item
    prependIcon="Refresh"
    aria-label="Check this sheet for updates"
    onClick={() => {
      checkSheet(sheetId);
      onDone?.();
    }}
  >
    Check this sheet for updates
  </Menu.Item>
);

/** Which shared rows are visible for this selection, by today's hide rules. */
const visibleActionRows = (
  { nodes, showEditActions, canDelete = true, onDelete }: SelectionActionRowsProps,
  hasSheetCheck: boolean
): Record<MoreActionId, boolean> => {
  const single = nodes.length === 1 ? nodes[0] : undefined;
  return {
    sheet: single != null && single.attrs.type !== "FILE_URL",
    arrange: showEditActions,
    update: hasSheetCheck && single?.attrs.type === "FILE_URL" && showEditActions,
    delete: canDelete && onDelete != null,
  };
};

const hasAnyRow = (visible: Record<MoreActionId, boolean>) =>
  MORE_ACTION_ORDER.some((id) => visible[id]);

/** Whether the shared rows would be empty (so a menu can skip its separator or itself). */
export const hasSelectionActionRows = (
  props: SelectionActionRowsProps,
  hasSheetCheck: boolean
): boolean => hasAnyRow(visibleActionRows(props, hasSheetCheck));

/**
 * The shared rows in `MORE_ACTION_ORDER`: Attach to sheet (or the sheet's name), Arrange, Check
 * this sheet for updates (sheets), separator, Delete. Rendered inside any cogs `Menu`.
 */
export const SelectionActionRows: React.FC<SelectionActionRowsProps> = (props) => {
  const { nodes, instance, canEdit, canDelete = true, onDelete, onDone } = props;
  const checkSheet = useSheetUpdateCheck(instance);
  const visible = visibleActionRows(props, checkSheet != null);
  const rows: Record<MoreActionId, ReactNode> = {
    sheet: (
      <SheetLinkMenuItem nodes={nodes} instance={instance} canEdit={canEdit} onDone={onDone} />
    ),
    arrange: <ArrangeSubmenu nodes={nodes} instance={instance} onDone={onDone} />,
    update:
      checkSheet && nodes[0] ? (
        <CheckSheetMenuItem sheetId={nodes[0].id()} checkSheet={checkSheet} onDone={onDone} />
      ) : null,
    delete: onDelete ? (
      <ActionMenuItem
        action="delete"
        destructive
        availability={getActionAvailability(instance, nodes, "delete", { canDelete })}
        onClick={() => {
          onDelete(nodes);
          onDone?.();
        }}
      />
    ) : null,
  };
  const hasRowBeforeDelete = MORE_ACTION_ORDER.some((id) => id !== "delete" && visible[id]);
  return (
    <>
      {MORE_ACTION_ORDER.map((id) =>
        visible[id] ? (
          <Fragment key={id}>
            {id === "delete" && hasRowBeforeDelete ? <Menu.Divider /> : null}
            {rows[id]}
          </Fragment>
        ) : null
      )}
    </>
  );
};

/** Why More actions has nothing for this selection; the slot stays, disabled with this reason. */
export const NO_MORE_ACTIONS_REASON = "No more actions";

/**
 * The More actions button and its menu (see `MORE_ACTION_ORDER`). When no row applies the button
 * stays in its slot, disabled with `NO_MORE_ACTIONS_REASON`.
 */
export const MoreActionsMenu: React.FC<SelectionActionRowsProps> = (props) => {
  const checkSheet = useSheetUpdateCheck(props.instance);
  const hasRows = hasSelectionActionRows(props, checkSheet != null);

  // The menu hides itself after any action row (a leaf `button` menuitem) is used, but stays open
  // when a submenu row (a `div` menuitem) is hovered or clicked.
  const hideMenu = useRef<(() => void) | null>(null);
  const onMenuClick = useCallback((e: MouseEvent<HTMLElement>) => {
    const row = (e.target as HTMLElement).closest('[role="menuitem"]');
    if (row?.tagName === "BUTTON" && row.getAttribute("aria-disabled") !== "true") {
      hideMenu.current?.();
    }
  }, []);

  if (!hasRows) {
    return shapeActionButton({
      label: "More actions",
      icon: "EllipsisHorizontal",
      disabledReason: NO_MORE_ACTIONS_REASON,
    });
  }

  return (
    <Dropdown
      placement="bottom-end"
      onMount={(tippy) => {
        hideMenu.current = () => tippy.hide();
      }}
      content={
        <Menu onMouseDown={(e) => e.preventDefault()} onClick={onMenuClick}>
          <SelectionActionRows {...props} />
        </Menu>
      }
    >
      {shapeActionButton({ label: "More actions", icon: "EllipsisHorizontal" })}
    </Dropdown>
  );
};

/** Why the Customize slot has nothing for this selection. */
export const NOTHING_TO_CUSTOMIZE_REASON = "Nothing to customize";

/**
 * The one rule for the floating toolbar's Customize slot: it holds "On the tag" (the unit), so it
 * applies to a selection with a time series tag, for editors. Cards always have Customize (fields).
 */
export function customizeDisabledReason(
  instance: Pick<ControlProps["instance"], "readOnly">,
  nodes: ControlProps["nodes"]
): string | undefined {
  if (!selectionHasTag(nodes)) return NOTHING_TO_CUSTOMIZE_REASON;
  if (instance.readOnly) return VIEW_ONLY_REASON;
  return undefined;
}

/** The Customize gear: the same look in the toolbar, the card header and anywhere else. */
export const customizeButton = ({
  onClick,
  disabledReason,
}: { onClick?: () => void; disabledReason?: string } = {}) =>
  shapeActionButton({ label: "Customize", icon: "Settings", onClick, disabledReason });

/**
 * The floating toolbar's Customize slot: a small popup with "On the tag" (Show unit) for the
 * selected time series tags. Disabled with its reason for any other selection, so the icon row
 * never shifts. Cards render their own Customize panel (fields, plus the tag section on a chip).
 */
export const CustomizeMenu: React.FC<ControlProps> = ({ nodes, instance }) => {
  useRefreshOnSave(instance);
  const reason = customizeDisabledReason(instance, nodes);
  if (reason) return customizeButton({ disabledReason: reason });
  return (
    <Dropdown
      placement="bottom-end"
      content={
        // A non-modal popup; the role keeps canvas shortcuts away from keys pressed inside it.
        // biome-ignore lint/a11y/useSemanticElements: see above
        <div
          role="dialog"
          aria-label="Customize"
          className="w-64 max-w-[calc(100vw-2rem)] rounded-md border border-gray-200 bg-white p-3 shadow-lg"
        >
          <TagDisplaySection instance={instance} nodes={nodes} />
        </div>
      }
    >
      {customizeButton()}
    </Dropdown>
  );
};
