import type { ReviewRow } from "@/Blueprint/updates/updates-review";
import { useDismissOnEscape } from "@/utils/blocking-surfaces";
import { LAYERS } from "@/utils/layers";
import { cn } from "@/utils/ui";
import { Button } from "@cognite/cogs.js";
import { useEffect, useRef } from "react";
import { createPortal } from "react-dom";
import styled from "styled-components";

import { KIND_LABELS, KIND_PILL_CLASSES } from "./updateRowText";

/** Sits at the clicked point, below the pointer. The point changes with every click. */
const Anchor = styled.div<{ $x: number; $y: number }>`
  position: fixed;
  left: ${({ $x }) => $x}px;
  top: ${({ $y }) => $y + 12}px;
  z-index: ${LAYERS.popup};
`;

export type UpdateBoxPopoverProps = {
  row: ReviewRow;
  x: number;
  y: number;
  onAccept: () => void;
  onDecline: () => void;
  onClose: () => void;
};

/** Accept / Decline for the change whose box was clicked on a sheet. */
export function UpdateBoxPopover({
  row,
  x,
  y,
  onAccept,
  onDecline,
  onClose,
}: UpdateBoxPopoverProps) {
  const ref = useRef<HTMLDivElement>(null);

  // Escape closes the popover before the canvas sees the key (it would drop the selection too).
  useDismissOnEscape(onClose);
  useEffect(() => {
    const onPointerDown = (event: MouseEvent) => {
      if (!ref.current?.contains(event.target as Node)) onClose();
    };
    document.addEventListener("mousedown", onPointerDown);
    return () => document.removeEventListener("mousedown", onPointerDown);
  }, [onClose]);

  const following = row.row.dependsOn !== undefined;
  const disabled = Boolean(row.row.blocked) || following;
  return createPortal(
    <Anchor $x={x} $y={y}>
      <section
        ref={ref}
        aria-label={`${KIND_LABELS[row.row.kind]}: ${row.row.title}`}
        className="flex w-56 flex-col gap-2 rounded-md border border-gray-200 bg-white p-2 text-xs shadow-lg"
      >
        <div className="flex min-w-0 items-center gap-2">
          <span
            className={cn(
              "shrink-0 rounded px-1.5 py-0.5 text-[10px] font-semibold",
              KIND_PILL_CLASSES[row.row.kind]
            )}
          >
            {KIND_LABELS[row.row.kind]}
          </span>
          <span className="min-w-0 flex-1 truncate font-medium text-gray-900" title={row.row.title}>
            {row.row.title}
          </span>
        </div>
        {row.row.blocked ? <p className="m-0 text-gray-500">{row.row.blocked}</p> : null}
        {following ? (
          <p className="m-0 text-gray-500">Applied together with the new document version.</p>
        ) : null}
        <div className="flex justify-end gap-1">
          {row.declined ? null : (
            <Button type="ghost" size="small" disabled={disabled} onClick={onDecline}>
              Decline
            </Button>
          )}
          <Button type="primary" size="small" disabled={disabled} onClick={onAccept}>
            Accept
          </Button>
        </div>
      </section>
    </Anchor>,
    document.body
  );
}
