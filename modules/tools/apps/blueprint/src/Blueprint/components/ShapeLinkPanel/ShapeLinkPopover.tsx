import { shapeActionButton } from "@/Blueprint/Blueprint/shape-actions";
import type { CogniteOrnate } from "@/ornate";
import { useDismissOnEscape } from "@/utils/blocking-surfaces";
import { Dropdown } from "@cognite/cogs.js";
import type { Node as KonvaNode } from "konva/lib/Node";
import { useRef, useState } from "react";

import { ShapeLinkPanel } from "./ShapeLinkPanel";
import { NOTHING_LINKED_REASON, linkPanelIsEmpty } from "./link-panel-model";

type Tippy = { hide: () => void };

type ShapeLinkPopoverProps = {
  ornate: CogniteOrnate | undefined;
  nodes: readonly KonvaNode[];
  canEdit: boolean;
  /** Why Link doesn't apply to this selection; the button stays in place, disabled. */
  disabledReason?: string;
};

/**
 * The Link button of the selection toolbar and of the asset / time series card header. It opens
 * the same `ShapeLinkPanel` the Inspector shows, so web links stay reachable while a card is open.
 * The panel only exists while the popup is open: each opening starts clean, and a search left open
 * can't keep catching Escape after the popup has closed.
 *
 * When Link doesn't apply (`disabledReason`), or a viewer's selection has nothing linked, the
 * button stays in its slot, disabled with the reason: the icon row never shifts and no popup opens
 * empty. The popup has one fixed width (the search box and its results fill it), so it never
 * resizes when a search opens or between selections.
 */
export function ShapeLinkPopover({
  ornate,
  nodes,
  canEdit,
  disabledReason,
}: ShapeLinkPopoverProps) {
  const [open, setOpen] = useState(false);
  const tippy = useRef<Tippy | null>(null);

  // The first Escape goes to a search or form inside (registered later), the next one closes this.
  useDismissOnEscape(() => tippy.current?.hide(), open);

  const reason =
    disabledReason ?? (linkPanelIsEmpty(nodes, canEdit) ? NOTHING_LINKED_REASON : undefined);
  if (reason) return shapeActionButton({ label: "Link", icon: "Link", disabledReason: reason });

  return (
    <Dropdown
      placement="bottom-start"
      onMount={(instance: Tippy) => {
        tippy.current = instance;
      }}
      onShow={() => setOpen(true)}
      onHidden={() => setOpen(false)}
      content={
        open ? (
          // A non-modal popup, so no <dialog> (it would bring its own positioning). The role also
          // keeps canvas shortcuts away from keys pressed on the popup's buttons.
          // biome-ignore lint/a11y/useSemanticElements: see above
          <div
            role="dialog"
            aria-label="Link"
            className="w-72 max-w-[calc(100vw-2rem)] rounded-md border border-gray-200 bg-white p-1 shadow-lg"
          >
            <ShapeLinkPanel ornate={ornate} nodes={nodes} canEdit={canEdit} inPopup />
          </div>
        ) : null
      }
    >
      {shapeActionButton({ label: "Link", icon: "Link" })}
    </Dropdown>
  );
}
