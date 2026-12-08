/**
 * Failure Modes accordion for the header. Collapsible list of available failure modes.
 */

import { ChevronDown, ChevronRight } from "lucide-react";
import { useState } from "react";
import {
	Collapsible,
	CollapsibleContent,
	CollapsibleTrigger,
} from "@/components/ui";
import { cn } from "@/utils/ui";
import { useConfig } from "../hooks/useConfig";

export function FailureModesSidebar() {
	const { config } = useConfig();
	const failureModes = config.failure_modes ?? [];
	const [open, setOpen] = useState(false);

	return (
		<Collapsible open={open} onOpenChange={setOpen}>
			<CollapsibleTrigger
				className={cn(
					"flex w-full items-center justify-between gap-2 rounded-lg border border-border bg-muted/50 px-3 py-2 text-left text-sm font-medium transition-colors",
					"hover:bg-accent hover:text-accent-foreground",
					"focus-visible:outline-none focus-visible:ring-[3px] focus-visible:ring-ring/50"
				)}
				aria-expanded={open}
			>
				<span className="text-foreground">
					Failure modes ({failureModes.length})
				</span>
				<span className="shrink-0 text-muted-foreground">
					{open ? (
						<ChevronDown className="size-4" aria-hidden />
					) : (
						<ChevronRight className="size-4" aria-hidden />
					)}
				</span>
			</CollapsibleTrigger>
			<CollapsibleContent>
				<ul className="mt-2 max-h-40 space-y-1 overflow-y-auto rounded-lg border border-border bg-card px-3 py-2 text-sm leading-relaxed text-muted-foreground">
					{failureModes.map((fm) => (
						<li
							key={fm.externalId ?? fm.name}
							className="list-inside list-disc"
						>
							{fm.name}
						</li>
					))}
				</ul>
			</CollapsibleContent>
		</Collapsible>
	);
}
