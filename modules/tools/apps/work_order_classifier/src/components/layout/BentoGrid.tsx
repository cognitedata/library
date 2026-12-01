/**
 * Bento-style grid for dashboard layout. Children can use colSpan/rowSpan for varied card sizes.
 */

import { motion } from "framer-motion";
import type { ReactNode } from "react";
import { cn } from "@/utils/ui";

const container = {
	hidden: {},
	show: {
		transition: { staggerChildren: 0.04 },
	},
};

const item = {
	hidden: { y: 8 },
	show: { y: 0 },
};

interface BentoGridProps {
	children: ReactNode;
	className?: string;
	/** Grid columns (default: responsive 1–2–3) */
	cols?: 1 | 2 | 3 | 4;
	gap?: "sm" | "md" | "lg";
	/** Enable stagger entrance animation */
	animate?: boolean;
}

const gapMap = { sm: "gap-3", md: "gap-4", lg: "gap-6" } as const;

export function BentoGrid({
	children,
	className,
	cols = 3,
	gap = "md",
	animate = true,
}: BentoGridProps) {
	const gridClass = cn(
		"grid w-full",
		cols === 1 && "grid-cols-1",
		cols === 2 && "grid-cols-1 md:grid-cols-2",
		cols === 3 && "grid-cols-1 md:grid-cols-2 xl:grid-cols-3",
		cols === 4 && "grid-cols-1 md:grid-cols-2 xl:grid-cols-3 2xl:grid-cols-4",
		gapMap[gap],
		className
	);

	if (animate) {
		return (
			<motion.div
				className={gridClass}
				variants={container}
				initial="hidden"
				animate="show"
			>
				{children}
			</motion.div>
		);
	}

	return <div className={gridClass}>{children}</div>;
}

interface BentoCellProps {
	children: ReactNode;
	className?: string;
	/** Column span (1–4) */
	colSpan?: 1 | 2 | 3 | 4;
	/** Row span */
	rowSpan?: 1 | 2 | 3;
	animate?: boolean;
}

const colSpanMap = {
	1: "col-span-1",
	2: "col-span-1 md:col-span-2",
	3: "col-span-1 md:col-span-2 xl:col-span-3",
	4: "col-span-1 md:col-span-2 xl:col-span-3 2xl:col-span-4",
} as const;

const rowSpanMap = {
	1: "row-span-1",
	2: "row-span-2",
	3: "row-span-3",
} as const;

export function BentoCell({
	children,
	className,
	colSpan = 1,
	rowSpan = 1,
	animate = true,
}: BentoCellProps) {
	const cellClass = cn(
		"flex h-full min-h-0 flex-col [&>*]:min-h-0 [&>*]:flex-1",
		colSpanMap[colSpan],
		rowSpanMap[rowSpan],
		className
	);

	if (animate) {
		return (
			<motion.div className={cellClass} variants={item}>
				{children}
			</motion.div>
		);
	}

	return <div className={cellClass}>{children}</div>;
}
