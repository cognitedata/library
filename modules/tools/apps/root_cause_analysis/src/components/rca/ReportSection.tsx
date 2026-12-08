import type { ComponentType, ReactNode } from "react";

import { cn } from "@/lib/utils";

export function ReportSection({
	icon: Icon,
	title,
	children,
	className,
}: {
	icon?: ComponentType<{ className?: string }>;
	title?: string;
	children: ReactNode;
	className?: string;
}) {
	const showHeading = Icon != null || Boolean(title);

	return (
		<section className={cn("px-6 py-6", className)}>
			{showHeading && (
				<h2 className="mb-3 flex items-center gap-2 text-lg font-semibold text-foreground print:text-black">
					{Icon ? (
						<Icon
							className="size-4 shrink-0 text-primary print:text-gray-700"
							aria-hidden
						/>
					) : null}
					{title}
				</h2>
			)}
			{children}
		</section>
	);
}
