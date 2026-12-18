import type {
	QueryObserverLoadingErrorResult,
	QueryObserverPendingResult,
	QueryObserverSuccessResult,
	UseQueryResult,
} from "@tanstack/react-query";
import { vi } from "vitest";

export type MockQueryResultOverrides<TData, TError = Error> = Partial<
	Omit<
		QueryObserverSuccessResult<TData, TError>,
		| "status"
		| "isSuccess"
		| "isPending"
		| "isError"
		| "isLoading"
		| "data"
		| "error"
	>
> & {
	status?: "success" | "pending" | "error";
	isSuccess?: boolean;
	isPending?: boolean;
	isError?: boolean;
	isLoading?: boolean;
	error?: TError | null;
};

/** Returns a full, strictly typed UseQueryResult<TData, TError> without type casts. */
export function mockQueryResult<TData, TError = Error>(
	data: TData,
	overrides: MockQueryResultOverrides<TData, TError> = {}
): UseQueryResult<TData, TError> {
	const base = {
		dataUpdatedAt: 0,
		errorUpdatedAt: 0,
		failureCount: 0,
		failureReason: null,
		errorUpdateCount: 0,
		isFetched: true,
		isFetchedAfterMount: true,
		isFetching: false,
		isInitialLoading: false,
		isPaused: false,
		isRefetching: false,
		isStale: false,
		fetchStatus: "idle" as const,
		promise: Promise.resolve(data),
		refetch: vi.fn(async () => result),
	};

	let result: UseQueryResult<TData, TError>;

	if (
		overrides.status === "pending" ||
		overrides.isPending === true ||
		overrides.isLoading === true
	) {
		const pendingResult: QueryObserverPendingResult<TData, TError> = {
			...base,
			...overrides,
			isEnabled: overrides.isEnabled ?? true,
			data: undefined,
			error: null,
			status: "pending",
			isPending: true,
			isLoading: overrides.isLoading ?? false,
			isSuccess: false,
			isError: false,
			isLoadingError: false,
			isRefetchError: false,
			isPlaceholderData: false,
		};
		result = pendingResult;
		return pendingResult;
	}

	if (
		overrides.status === "error" ||
		overrides.isError === true ||
		(overrides.error !== undefined && overrides.error !== null)
	) {
		const errorValue = overrides.error;
		if (errorValue === undefined || errorValue === null) {
			throw new Error(
				"mockQueryResult: provide an `error` value when mocking an error query result"
			);
		}
		const errorResult: QueryObserverLoadingErrorResult<TData, TError> = {
			...base,
			...overrides,
			isEnabled: overrides.isEnabled ?? true,
			data: undefined,
			error: errorValue,
			status: "error",
			isError: true,
			isLoadingError: true,
			isPending: false,
			isLoading: false,
			isSuccess: false,
			isRefetchError: false,
			isPlaceholderData: false,
		};
		result = errorResult;
		return errorResult;
	}

	const successResult: QueryObserverSuccessResult<TData, TError> = {
		...base,
		...overrides,
		isEnabled: overrides.isEnabled ?? true,
		data,
		error: null,
		status: "success",
		isSuccess: true,
		isPending: false,
		isLoading: false,
		isError: false,
		isLoadingError: false,
		isRefetchError: false,
		isPlaceholderData: false,
	};
	result = successResult;
	return successResult;
}
