import { Button } from "@cognite/aura/components/button";

import { cn } from "@/lib/utils";

export interface EmptyStateWithActionProps {
	message: string;
	actionLabel: string;
	onAction?: () => void;
	className?: string;
}

export function EmptyStateWithAction({
	message,
	actionLabel,
	onAction,
	className,
}: EmptyStateWithActionProps) {
	return (
		<div
			className={cn(
				"mx-auto flex max-w-3xl flex-col items-center gap-4 p-8 text-center",
				className
			)}
		>
			<p className="text-sm text-muted-foreground">{message}</p>
			<Button variant="secondary" onClick={onAction}>
				{actionLabel}
			</Button>
		</div>
	);
}
