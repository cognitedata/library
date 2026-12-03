/**
 * Clean SaaS card: single centered container with subtle shadow.
 * Supports default and success (classification result) variants.
 */

import { Badge } from "@cognite/aura/components";
import type { LucideIcon } from "lucide-react";
import type { ReactNode } from "react";
import { cn } from "@/utils/ui";

interface DataCardProps {
	children: ReactNode;
	className?: string;
	/** Optional icon (Lucide) */
	icon?: LucideIcon;
	title?: string;
	description?: string;
	/** Badge or count in header */
	badge?: string | number;
	/** Header action (e.g. button) */
	action?: ReactNode;
	/** Success state: green top border + success badge (e.g. for classification results) */
	variant?: "default" | "success";
}

export function DataCard({
	children,
	className,
	icon: Icon,
	title,
	description,
	badge,
	action,
	variant = "default",
}: DataCardProps) {
	const isSuccess = variant === "success";

	return (
		<div
			className={cn(
				"flex min-h-0 flex-col overflow-hidden rounded-xl bg-card transition-colors",
				"shadow-sm",
				!isSuccess && "border border-border",
				isSuccess && "border border-border border-t-4 border-t-emerald-500",
				className
			)}
		>
			{(title || Icon || badge != null || action) && (
				<div className="flex shrink-0 items-center justify-between gap-2 border-b border-border px-4 py-3">
					<div className="flex min-w-0 flex-1 items-center gap-2">
						{Icon && (
							<span
								className="flex size-8 shrink-0 items-center justify-center rounded-lg bg-muted text-muted-foreground"
								aria-hidden="true"
							>
								<Icon className="size-4" />
							</span>
						)}
						<div className="min-w-0 flex-1">
							{title && (
								<span className="block truncate text-sm font-semibold tracking-tight">
									{title}
								</span>
							)}
							{description && (
								<span className="block truncate text-xs text-muted-foreground">
									{description}
								</span>
							)}
						</div>
						{badge != null && (
							<Badge
								variant={isSuccess ? "success" : "secondary"}
								className="shrink-0"
							>
								{badge}
							</Badge>
						)}
					</div>
					{action}
				</div>
			)}
			<div className="min-h-0 flex-1 overflow-auto p-4">{children}</div>
		</div>
	);
}
