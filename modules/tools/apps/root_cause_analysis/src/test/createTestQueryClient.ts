import { QueryClient } from "@tanstack/react-query";

/** Creates a QueryClient configured for isolated unit tests (no retries, immediate GC). */
export function createTestQueryClient(): QueryClient {
	return new QueryClient({
		defaultOptions: {
			queries: { retry: false, gcTime: 0 },
			mutations: { retry: false, gcTime: 0 },
		},
	});
}
