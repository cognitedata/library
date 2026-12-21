/**
 * React utilities for CDF operations
 */

import { useCogniteSdk } from "@cognite/app-sdk/react";

// ============================================================================
// Cache Timing Constants
// ============================================================================

/**
 * Standard cache timing constants
 */
export const CACHE_STALE_TIME = {
  /** 10 seconds - For rapidly changing data */
  SHORT: 10 * 1000,
  /** 30 seconds - Default for most queries */
  MEDIUM: 30 * 1000,
  /** 1 minute - For relatively stable data */
  LONG: 60 * 1000,
  /** 5 minutes - For rarely changing data */
  VERY_LONG: 5 * 60 * 1000,
} as const;

// ============================================================================
// SDK Hook
// ============================================================================

/**
 * Hook to access the CDF SDK with loading state
 */
export function useSDK() {
  const sdk = useCogniteSdk();

  return {
    sdk,
    isLoading: false,
  };
}
