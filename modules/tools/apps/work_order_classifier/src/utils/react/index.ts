/**
 * React utilities for CDF operations.
 */

import { useCogniteSdk } from "@cognite/app-sdk/react";

/**
 * Hook to access the CDF SDK with loading state.
 */
export function useSDK() {
	const sdk = useCogniteSdk();

	return {
		sdk,
		isLoading: !sdk,
	};
}
