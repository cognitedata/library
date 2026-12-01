/**
 * Empty state: illustration area + title + description + optional CTA. Use instead of plain text.
 */

import { motion } from "framer-motion";
import type { LucideIcon } from "lucide-react";
import type { ReactNode } from "react";
import { cn } from "@/utils/ui";

interface EmptyStateProps {
	icon?: LucideIcon;
	title: string;
	description?: string;
	action?: ReactNode;
	className?: string;
	/** Optional graphic (e.g. SVG or custom component) */
	graphic?: ReactNode;
}

export function EmptyState({
	icon: Icon,
	title,
	description,
	action,
	className,
	graphic,
}: EmptyStateProps) {
	return (
		<motion.div
			aria-label={title}
			className={cn(
				"flex flex-col items-center justify-center rounded-xl border border-dashed border-border bg-muted/30 py-12 px-6 text-center",
				className
			)}
			initial={{ y: 6 }}
			animate={{ y: 0 }}
			transition={{ duration: 0.2 }}
		>
			{graphic ??
				(Icon && (
					<motion.span
						className="mb-4 flex size-14 items-center justify-center rounded-2xl bg-muted text-muted-foreground"
						aria-hidden="true"
						initial={{ scale: 0.95 }}
						animate={{ scale: 1 }}
						transition={{ delay: 0.05, duration: 0.2 }}
					>
						<Icon className="size-7" />
					</motion.span>
				))}
			<h3 className="text-sm font-semibold">{title}</h3>
			{description && (
				<p className="mt-1 max-w-sm text-xs text-muted-foreground">
					{description}
				</p>
			)}
			{action && <div className="mt-4">{action}</div>}
		</motion.div>
	);
}
