import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import React from "react";
import ReactDOM from "react-dom/client";
import App from "./App.tsx";

import "./style.css";

const NON_RETRYABLE_HTTP_STATUSES = new Set([401, 403, 404]);

function getErrorHttpStatus(error: unknown): number | undefined {
	if (typeof error !== "object" || error === null) return undefined;
	if ("status" in error && typeof error.status === "number") {
		return error.status;
	}
	if ("statusCode" in error && typeof error.statusCode === "number") {
		return error.statusCode;
	}
	return undefined;
}

export function shouldRetryQuery(
	failureCount: number,
	error: unknown
): boolean {
	const status = getErrorHttpStatus(error);
	if (status !== undefined && NON_RETRYABLE_HTTP_STATUSES.has(status)) {
		return false;
	}
	return failureCount < 3;
}

const queryClient = new QueryClient({
	defaultOptions: {
		queries: {
			staleTime: 5 * 60 * 1000, // 5 minutes
			gcTime: 10 * 60 * 1000, // 10 minutes
			retry: shouldRetryQuery,
		},
	},
});

const rootElement = document.getElementById("root");
if (rootElement) {
	ReactDOM.createRoot(rootElement).render(
		<React.StrictMode>
			<QueryClientProvider client={queryClient}>
				<App />
			</QueryClientProvider>
		</React.StrictMode>
	);
}
