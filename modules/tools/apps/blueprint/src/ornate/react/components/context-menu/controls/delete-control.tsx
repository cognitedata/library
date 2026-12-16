import { getActionAvailability } from "@/ornate/actions/availability";
import { ActionIconButton } from "../../actions/action-ui";

import type { ControlProps } from "./types";

export type DeleteControlProps = ControlProps & {
  /** The app's single delete path (closes cards, offers Undo). */
  onDelete: (nodes: ControlProps["nodes"]) => void;
  canDelete?: boolean;
};

/** Delete: undoable, asks only before deleting locked items - always the last control in the menu. */
export const DeleteControl: React.FC<DeleteControlProps> = ({
  nodes,
  instance,
  onDelete,
  canDelete = true,
}) => {
  const availability = getActionAvailability(instance, nodes, "delete", { canDelete });
  return (
    <ActionIconButton
      action="delete"
      availability={availability}
      destructive
      onClick={() => onDelete(nodes)}
    />
  );
};
