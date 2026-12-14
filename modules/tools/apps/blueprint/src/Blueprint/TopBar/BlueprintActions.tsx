import {
  type BlueprintActionAvailability,
  type BlueprintActionId,
  getVisibleBlueprintActions,
  separatorBeforeMenuItem,
} from "@/Blueprint/utils/blueprint-actions";
import {
  DropdownMenu,
  DropdownMenuContent,
  DropdownMenuItem,
  DropdownMenuSeparator,
  DropdownMenuTrigger,
} from "@/components/aura/dropdown-menu";
import { Button, Tooltip } from "@cognite/cogs.js";
import { IconDots } from "@tabler/icons-react";
import { Fragment, useRef } from "react";

type BlueprintActionsProps = {
  availability: BlueprintActionAvailability;
  onAction: (id: BlueprintActionId) => void;
};

const ITEM_CLASS = "!text-gray-900 focus:!text-gray-900 data-[highlighted]:!text-gray-900";
const DELETE_ITEM_CLASS = "!text-red-600 focus:!text-red-600 data-[highlighted]:!text-red-600";

/** Download and Share buttons plus the three-dot menu, in the same look and order as Home's row. */
export function BlueprintActions({ availability, onAction }: BlueprintActionsProps) {
  const { buttons, menuItems } = getVisibleBlueprintActions(availability, "blueprint");
  const renameChosenRef = useRef(false);

  if (buttons.length === 0 && menuItems.length === 0) return null;

  return (
    <span className="inline-flex items-center gap-1">
      {buttons.map((action) => (
        <Tooltip key={action.id} content={action.label}>
          <Button type="ghost" aria-label={action.label} onClick={() => onAction(action.id)}>
            <action.icon className="size-4" aria-hidden />
          </Button>
        </Tooltip>
      ))}
      {menuItems.length > 0 && (
        <DropdownMenu modal={false}>
          <Tooltip content="More actions">
            <span className="inline-flex">
              <DropdownMenuTrigger asChild>
                <Button type="ghost" aria-label="More actions">
                  <IconDots className="size-4" aria-hidden />
                </Button>
              </DropdownMenuTrigger>
            </span>
          </Tooltip>
          <DropdownMenuContent
            align="end"
            onCloseAutoFocus={(e) => {
              // The title takes focus for editing; returning it to the trigger would end the edit.
              if (renameChosenRef.current) e.preventDefault();
              renameChosenRef.current = false;
            }}
          >
            {menuItems.map((action, index) => (
              <Fragment key={action.id}>
                {separatorBeforeMenuItem(action, index) && <DropdownMenuSeparator />}
                <DropdownMenuItem
                  className={action.destructive ? DELETE_ITEM_CLASS : ITEM_CLASS}
                  onSelect={() => {
                    renameChosenRef.current = action.id === "rename";
                    onAction(action.id);
                  }}
                >
                  <action.icon
                    className={action.destructive ? "text-red-600" : undefined}
                    aria-hidden
                  />
                  {action.label}
                </DropdownMenuItem>
              </Fragment>
            ))}
          </DropdownMenuContent>
        </DropdownMenu>
      )}
    </span>
  );
}
