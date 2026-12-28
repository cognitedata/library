import { Loader } from "@cognite/aura/components/loader";
import type { ReactNode } from "react";

import { cn } from "@/lib/utils";

export interface LoadingRowProps {
	message: ReactNode;
	size?: number;
	className?: string;
}

export function LoadingRow({ message, size = 16, className }: LoadingRowProps) {
	return (
		<div
			role="status"
			className={cn(
				"flex items-center gap-3 text-sm text-muted-foreground",
				className
			)}
		>
			<Loader size={size} aria-hidden />
			{message}
		</div>
	);
}
