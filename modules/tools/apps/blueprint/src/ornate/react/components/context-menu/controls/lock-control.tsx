import { VIEW_ONLY_REASON } from "@/ornate/actions/availability";
import { executeToggleLock } from "@/ornate/actions/execute";
import { selectionLock } from "@/ornate/lock/selection";
import { useEffect, useReducer } from "react";
import { ActionIconButton } from "../../actions/action-ui";

import type { ControlProps } from "./types";

export const LockControl: React.FC<ControlProps> = ({ nodes, instance }) => {
  const [, refresh] = useReducer((revision: number) => revision + 1, 0);
  useEffect(() => {
    instance.stage.on(instance.SAVE_EVENT, refresh);
    return () => {
      instance.stage.off(instance.SAVE_EVENT, refresh);
    };
  }, [instance]);
  const { unlock: isLocked, reason: lockReason } = selectionLock(instance, nodes);
  const action = isLocked ? "unlock" : "lock";
  const reason = instance.readOnly ? VIEW_ONLY_REASON : lockReason;

  const handleClick = () => {
    executeToggleLock(instance, nodes);
  };

  // The button shows the current state (closed padlock = locked) and names the action in its tooltip.
  return (
    <ActionIconButton
      action={action}
      availability={reason ? { enabled: false, reason } : { enabled: true }}
      icon={isLocked ? "Lock" : "Unlock"}
      pressed={isLocked}
      onClick={handleClick}
    />
  );
};
