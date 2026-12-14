import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/aura/tooltip";
import type { ReactNode } from "react";

type SearchResultTooltipProps = {
  content: ReactNode;
  children: ReactNode;
};

/** Portaled tooltip so hover cards render above the canvas and are not clipped by sidebar overflow. */
export function SearchResultTooltip({ content, children }: SearchResultTooltipProps) {
  return (
    <Tooltip>
      <TooltipTrigger asChild>
        <div className="min-w-0 w-full overflow-x-hidden text-left">{children}</div>
      </TooltipTrigger>
      <TooltipContent side="right" sideOffset={8} className="max-w-sm">
        {content}
      </TooltipContent>
    </Tooltip>
  );
}
