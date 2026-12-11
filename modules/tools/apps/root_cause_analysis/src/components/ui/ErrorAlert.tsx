import { Button } from "@cognite/aura/components/button";
import { IconAlertCircle, IconRefresh } from "@tabler/icons-react";
import type { ReactNode } from "react";

import { cn } from "@/lib/utils";

export interface ErrorAlertProps {
	title?: string;
	message?: ReactNode;
	children?: ReactNode;
	onRetry?: () => void;
	retryLabel?: string;
	isRetrying?: boolean;
	centered?: boolean;
	className?: string;
}

export function ErrorAlert({
	title,
	message,
	children,
	onRetry,
	retryLabel = "Retry",
	isRetrying = false,
	centered = false,
	className,
}: ErrorAlertProps) {
	if (centered) {
		return (
			<div
				role="alert"
				className={cn(
					"flex flex-col items-center gap-4 rounded-lg border border-destructive/30 bg-destructive/10 p-6",
					className
				)}
			>
				<IconAlertCircle className="h-8 w-8 text-destructive/70" aria-hidden />
				{title && (
					<p className="text-center text-sm font-medium text-destructive">
						{title}
					</p>
				)}
				{message && (
					<p className="text-center text-sm text-muted-foreground">{message}</p>
				)}
				{children}
				{onRetry && (
					<Button variant="secondary" onClick={onRetry} disabled={isRetrying}>
						<IconRefresh className="mr-2 h-4 w-4" aria-hidden />
						{retryLabel}
					</Button>
				)}
			</div>
		);
	}

	return (
		<div
			role="alert"
			className={cn(
				"flex flex-col gap-3 rounded-lg border border-destructive/30 bg-destructive/10 p-5",
				className
			)}
		>
			<div className="flex items-start gap-3">
				<IconAlertCircle
					className="mt-0.5 h-5 w-5 shrink-0 text-destructive"
					aria-hidden
				/>
				<div className="space-y-1">
					{title && (
						<p className="text-sm font-medium text-destructive">{title}</p>
					)}
					{message && (
						<p className="text-sm text-muted-foreground">{message}</p>
					)}
					{children}
				</div>
			</div>
			{onRetry && (
				<Button
					variant="secondary"
					className="self-start"
					onClick={onRetry}
					disabled={isRetrying}
				>
					<IconRefresh className="mr-2 h-4 w-4" aria-hidden />
					{retryLabel}
				</Button>
			)}
		</div>
	);
}
