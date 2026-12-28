import type { FallbackProps } from "react-error-boundary";

import { ErrorAlert } from "@/components/ui/ErrorAlert";

export function AppErrorFallback({ error, resetErrorBoundary }: FallbackProps) {
	const message =
		error instanceof Error ? error.message : "An unexpected error occurred";

	return (
		<div className="flex min-h-screen items-center justify-center bg-background p-8">
			<ErrorAlert
				title="Something went wrong"
				message={message}
				onRetry={resetErrorBoundary}
				retryLabel="Try again"
				className="w-full max-w-lg gap-4 p-6"
			/>
		</div>
	);
}
