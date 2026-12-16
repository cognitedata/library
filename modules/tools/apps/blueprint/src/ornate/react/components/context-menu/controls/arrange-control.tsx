import { Button, Dropdown, Menu, Tooltip } from "@cognite/cogs.js";

import { tooltipWithReason } from "@/components/tooltipWithReason";
import {
  type ActionAvailability,
  VIEW_ONLY_REASON,
  getActionAvailability,
} from "@/ornate/actions/availability";
import { executeArrange } from "@/ornate/actions/execute";
import { ACTION_UI } from "@/ornate/actions/ui-meta";
import type { ArrangeOp } from "@/ornate/arrange/arrange";
import { ActionMenuItem } from "../../actions/action-ui";

import type { ControlProps } from "./types";

export const ARRANGE_MENU_ORDER: readonly ArrangeOp[] = ["front", "forward", "backward", "back"];

/** The reason all disabled rows agree on, or `fallback` when they differ. */
const sharedReason = (all: ActionAvailability[], fallback: string): string => {
  const reasons = new Set(all.map((a) => (a.enabled ? undefined : a.reason)));
  const [only] = [...reasons];
  return reasons.size === 1 && only ? only : fallback;
};

/** The four arrange rows, shared by the selection menu, card headers and the right-click menu. */
export const ArrangeMenuItems: React.FC<ControlProps & { onDone?: () => void }> = ({
  nodes,
  instance,
  onDone,
}) => (
  <>
    {ARRANGE_MENU_ORDER.map((op) => (
      <ActionMenuItem
        key={op}
        action={op}
        availability={getActionAvailability(instance, nodes, op)}
        onClick={() => {
          executeArrange(instance, nodes, op);
          onDone?.();
        }}
      />
    ))}
  </>
);

/** Why "Arrange" is inert for this selection (view-only, or the reason every row shares), if it is. */
export const arrangeDisabledReason = (
  nodes: ControlProps["nodes"],
  instance: ControlProps["instance"]
): string | undefined => {
  if (instance.readOnly) return VIEW_ONLY_REASON;
  const all = ARRANGE_MENU_ORDER.map((op) => getActionAvailability(instance, nodes, op));
  return all.some((a) => a.enabled) ? undefined : sharedReason(all, "Nothing to reorder");
};

/** "Arrange" button: opens the four stacking actions. */
export const ArrangeControl: React.FC<ControlProps> = ({ nodes, instance }) => {
  const ui = ACTION_UI.arrange;
  const disabledReason = arrangeDisabledReason(nodes, instance);
  return (
    <Dropdown
      disabled={instance.readOnly}
      content={
        <Menu onMouseDown={(e) => e.preventDefault()}>
          <ArrangeMenuItems nodes={nodes} instance={instance} />
        </Menu>
      }
    >
      <Tooltip
        content={disabledReason ? tooltipWithReason(ui.name, disabledReason) : ui.name}
        position="bottom"
      >
        <span className="inline-flex">
          <Button type="ghost" icon={ui.icon} aria-label={ui.name} disabled={instance.readOnly} />
        </span>
      </Tooltip>
    </Dropdown>
  );
};
