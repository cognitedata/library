import { Icon, Tooltip } from "@cognite/cogs.js";

/** Shows that the card can be moved by its header; the header itself carries the drag handlers. */
export const CardDragGrip: React.FC = () => (
  <Tooltip content="Drag the header to move this card">
    <span
      className="pointer-events-auto absolute left-1/2 top-0.5 inline-flex -translate-x-1/2 items-center text-neutral-500"
      data-testid="card-drag-grip"
      aria-hidden="true"
    >
      <Icon type="DragHandle" size={14} />
    </span>
  </Tooltip>
);
