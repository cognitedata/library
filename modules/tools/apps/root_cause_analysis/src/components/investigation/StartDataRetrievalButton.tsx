import { Button, buttonVariants } from "@cognite/aura/components/button";
import {
	DropdownMenu,
	DropdownMenuContent,
	DropdownMenuItem,
	DropdownMenuTrigger,
} from "@cognite/aura/components/dropdown-menu";
import {
	IconArrowRight,
	IconChevronDown,
	IconRefresh,
} from "@tabler/icons-react";

import { useStartDataRetrievalViewModel } from "@/hooks/useStartDataRetrievalViewModel";
import { cn } from "@/lib/utils";

interface StartDataRetrievalButtonProps {
	className?: string;
}

export function StartDataRetrievalButton({
	className,
}: StartDataRetrievalButtonProps) {
	const {
		isCheckingStore,
		showCachedMenu,
		cacheAgeLabel,
		handleRunFresh,
		handleUseCached,
	} = useStartDataRetrievalViewModel();

	const primaryButtonClass = cn(
		buttonVariants({ variant: "default" }),
		"shadow-sm px-10 py-4 text-base font-semibold gap-3 shrink-0",
		showCachedMenu && "rounded-r-none",
		className
	);

	const dropdownTriggerClass = cn(
		buttonVariants({ variant: "default" }),
		"rounded-l-none rounded-r-lg border-l border-white/25 px-3 py-4 shadow-sm"
	);

	if (!showCachedMenu) {
		return (
			<Button
				type="button"
				onClick={handleRunFresh}
				disabled={isCheckingStore}
				className={primaryButtonClass}
			>
				{isCheckingStore ? "Checking for saved data…" : "Start data retrieval"}
				{!isCheckingStore && <IconArrowRight className="h-5 w-5" aria-hidden />}
			</Button>
		);
	}

	return (
		<div className={cn("inline-flex shrink-0 items-stretch", className)}>
			<Button
				type="button"
				onClick={handleUseCached}
				className={primaryButtonClass}
			>
				Continue to data retrieval
				<IconArrowRight className="h-5 w-5" aria-hidden />
			</Button>
			<DropdownMenu>
				<DropdownMenuTrigger
					aria-label="Data retrieval options"
					className={dropdownTriggerClass}
				>
					<IconChevronDown className="h-4 w-4" aria-hidden />
				</DropdownMenuTrigger>
				<DropdownMenuContent align="end" className="min-w-[240px]">
					<DropdownMenuItem onClick={handleRunFresh}>
						<IconRefresh
							className="h-4 w-4 text-muted-foreground"
							aria-hidden
						/>
						Run fresh data retrieval
						{cacheAgeLabel && (
							<span className="ml-auto text-xs text-muted-foreground">
								{cacheAgeLabel}
							</span>
						)}
					</DropdownMenuItem>
				</DropdownMenuContent>
			</DropdownMenu>
		</div>
	);
}
