import { DisabledReasonTooltip } from "@/components/DisabledReasonTooltip";
import { cn } from "@/utils/ui";
import { type ReactNode, createContext, useContext } from "react";

import { PANEL_ACTION_CLASS, PANEL_ACTION_DANGER_CLASS, PANEL_ACTION_MENU_CLASS } from "./elements";

/** True inside the Link popup: rows take menu-row metrics (`PANEL_ACTION_MENU_CLASS`). */
export const PanelInPopupContext = createContext(false);

type PanelActionProps = {
  label: string;
  icon?: ReactNode;
  onClick: () => void;
  /** Why the action can't run now ("Locked — unlock to edit"); disables it and says so. */
  disabledReason?: string;
  danger?: boolean;
  /** Something after the label, e.g. an "opens in a new tab" icon. */
  trailing?: ReactNode;
  title?: string;
};

/**
 * One action row. The tooltip wrapper always renders, so the row keeps its full-width box whether
 * or not it is disabled.
 */
export function PanelAction({
  label,
  icon,
  onClick,
  disabledReason,
  danger,
  trailing,
  title,
}: PanelActionProps) {
  const inPopup = useContext(PanelInPopupContext);
  return (
    <DisabledReasonTooltip reason={disabledReason} alwaysRenderWrapper className="block w-full">
      <button
        type="button"
        className={cn(
          PANEL_ACTION_CLASS,
          inPopup && PANEL_ACTION_MENU_CLASS,
          danger && PANEL_ACTION_DANGER_CLASS
        )}
        disabled={!!disabledReason}
        title={title}
        onClick={onClick}
      >
        {icon ? (
          <span aria-hidden className="flex shrink-0">
            {icon}
          </span>
        ) : null}
        <span className="min-w-0 flex-1 break-words">{label}</span>
        {trailing ? (
          <span aria-hidden className="flex shrink-0 text-gray-500">
            {trailing}
          </span>
        ) : null}
      </button>
    </DisabledReasonTooltip>
  );
}
