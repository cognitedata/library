/**
 * App shell: wraps main content with consistent padding and max-width. Dashboard-centric layout.
 */

import { motion } from "framer-motion";
import type { ReactNode } from "react";
import { cn } from "@/utils/ui";

interface AppShellProps {
	children: ReactNode;
	className?: string;
	/** Max width of content (default: 7xl) */
	maxWidth?: "5xl" | "6xl" | "7xl" | "full";
	/** Enable page entrance animation */
	animate?: boolean;
}

const maxWidthMap = {
	"5xl": "max-w-5xl",
	"6xl": "max-w-6xl",
	"7xl": "max-w-7xl",
	full: "max-w-full",
} as const;

export function AppShell({
	children,
	className,
	maxWidth = "7xl",
	animate = true,
}: AppShellProps) {
	const content = (
		<div
			className={cn(
				"mx-auto flex min-h-full w-full flex-1 flex-col px-4 py-6 pb-24 sm:px-6 lg:px-8",
				maxWidthMap[maxWidth],
				className
			)}
		>
			{children}
		</div>
	);

	if (animate) {
		return (
			<motion.div
				className="flex min-h-0 flex-1 flex-col overflow-y-auto"
				initial={{ y: 6 }}
				animate={{ y: 0 }}
				transition={{ duration: 0.2 }}
			>
				{content}
			</motion.div>
		);
	}

	return (
		<div className="flex min-h-0 flex-1 flex-col overflow-y-auto">
			{content}
		</div>
	);
}
