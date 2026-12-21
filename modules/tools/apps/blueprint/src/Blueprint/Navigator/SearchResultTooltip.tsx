import { Tooltip } from "@cognite/cogs.js";
import type { ReactNode } from "react";

type SearchResultTooltipProps = {
  content: ReactNode;
  children: ReactNode;
};

/** Portaled tooltip so hover cards render above the canvas and are not clipped by sidebar overflow. */
export function SearchResultTooltip({ content, children }: SearchResultTooltipProps) {
  return (
    <Tooltip content={content} placement="right">
      <div className="min-w-0 w-full overflow-x-hidden text-left">{children}</div>
    </Tooltip>
  );
}
