import { SubmenuRowLabel } from "@/Blueprint/Blueprint/SubmenuRowLabel";
import { buildAttachmentChoices } from "@/Blueprint/Inspector/attachment-options";
import { changeAttachment } from "@/ornate/attachment";
import type { ControlProps } from "@/ornate/react/components/context-menu/controls/types";
import { Menu } from "@cognite/cogs.js";
import { useEffect, useReducer } from "react";

type SheetLinkMenuItemProps = ControlProps & { canEdit: boolean; onDone?: () => void };

/**
 * The sheet row of the More actions menu: picks the sheet one selected shape belongs to (same
 * choices as the Inspector's "Attached to"). While attached it shows the sheet's name; otherwise
 * "Attach to sheet" with a dot. A row that can't change (an annotation box, a locked item, a
 * viewer) says why in a quick tooltip and doesn't open.
 */
export const SheetLinkMenuItem: React.FC<SheetLinkMenuItemProps> = ({
  nodes,
  instance,
  canEdit,
  onDone,
}) => {
  const [, refresh] = useReducer((revision: number) => revision + 1, 0);
  useEffect(() => {
    instance.stage.on(instance.SAVE_EVENT, refresh);
    return () => {
      instance.stage.off(instance.SAVE_EVENT, refresh);
    };
  }, [instance]);

  const node = nodes.length === 1 ? nodes[0] : undefined;
  // Sheets themselves can't be attached to a sheet.
  if (!node || node.attrs.type === "FILE_URL") return null;

  const { options, current, reason } = buildAttachmentChoices(instance, node, canEdit);
  const currentOption = options.find((o) => o.value === current);
  const isAttached = current !== "";
  const label = isAttached ? (currentOption?.label ?? "Sheet") : "Attach to sheet";

  return (
    <Menu.Submenu
      disabledReason={reason}
      content={
        <Menu className="max-h-72 overflow-y-auto" onMouseDown={(e) => e.preventDefault()}>
          {options.map((option) => (
            <Menu.Item
              key={option.value || "none"}
              disabled={option.isDisabled}
              aria-label={option.label}
              appendIcon={option.value === current ? "Checkmark" : undefined}
              onClick={() => {
                changeAttachment(instance, node, option.value);
                onDone?.();
              }}
            >
              {option.label}
            </Menu.Item>
          ))}
        </Menu>
      }
    >
      <span
        className="flex max-w-56 items-center gap-2"
        data-testid="sheet-link-control"
        aria-label={isAttached ? `Attached to ${label}` : label}
      >
        <SubmenuRowLabel icon="Document">{label}</SubmenuRowLabel>
        {isAttached ? null : (
          <span
            className="size-2 flex-none rounded-full bg-amber-500"
            data-testid="sheet-link-unattached-dot"
            aria-hidden
          />
        )}
      </span>
    </Menu.Submenu>
  );
};
