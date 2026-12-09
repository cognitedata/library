import { Button, buttonVariants } from "@cognite/aura/components/button";
import {
	DropdownMenu,
	DropdownMenuContent,
	DropdownMenuItem,
	DropdownMenuTrigger,
} from "@cognite/aura/components/dropdown-menu";
import { IconChevronDown, IconRefresh } from "@tabler/icons-react";
import type { ReactNode } from "react";

import { cn } from "@/lib/utils";

export interface SplitCacheButtonProps {
	isCheckingStore: boolean;
	showCachedMenu: boolean;
	freshLabel: string;
	cachedLabel: string;
	menuAriaLabel: string;
	rerunLabel: string;
	cacheAgeLabel?: string | null;
	trailingIcon?: ReactNode;
	primaryButtonClassName?: string;
	dropdownTriggerClassName?: string;
	className?: string;
	onRunFresh: () => void;
	onUseCached: () => void;
}

export function SplitCacheButton({
	isCheckingStore,
	showCachedMenu,
	freshLabel,
	cachedLabel,
	menuAriaLabel,
	rerunLabel,
	cacheAgeLabel,
	trailingIcon,
	primaryButtonClassName,
	dropdownTriggerClassName,
	className,
	onRunFresh,
	onUseCached,
}: SplitCacheButtonProps) {
	const primaryButtonClass = cn(
		buttonVariants({ variant: "default" }),
		"shadow-sm shrink-0",
		primaryButtonClassName,
		showCachedMenu && "rounded-r-none",
		className
	);

	const dropdownTriggerClass = cn(
		buttonVariants({ variant: "default" }),
		"rounded-l-none rounded-r-lg border-l border-white/25 px-3 shadow-sm",
		dropdownTriggerClassName
	);

	if (!showCachedMenu) {
		return (
			<Button
				type="button"
				onClick={onRunFresh}
				disabled={isCheckingStore}
				className={primaryButtonClass}
			>
				{isCheckingStore ? "Checking for saved data…" : freshLabel}
				{!isCheckingStore && trailingIcon}
			</Button>
		);
	}

	return (
		<div className={cn("inline-flex shrink-0 items-stretch", className)}>
			<Button
				type="button"
				onClick={onUseCached}
				className={primaryButtonClass}
			>
				{cachedLabel}
				{trailingIcon}
			</Button>
			<DropdownMenu>
				<DropdownMenuTrigger
					aria-label={menuAriaLabel}
					className={dropdownTriggerClass}
				>
					<IconChevronDown className="h-4 w-4" aria-hidden />
				</DropdownMenuTrigger>
				<DropdownMenuContent align="end" className="min-w-[240px]">
					<DropdownMenuItem onClick={onRunFresh}>
						<IconRefresh
							className="h-4 w-4 text-muted-foreground"
							aria-hidden
						/>
						{rerunLabel}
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
