/**
 * React utilities for CDF operations
 *
 * Following patterns from: learning/react/create-cdf-query-hook-factory.md
 */

import { useCogniteSdk } from "@cognite/app-sdk/react";
import type { CogniteClient } from "@cognite/sdk";
import { type UseQueryOptions, type UseQueryResult, useQuery } from "@tanstack/react-query";

// ============================================================================
// Cache Timing Constants
// ============================================================================

/**
 * Standard cache timing constants
 *
 * @example
 * ```typescript
 * import { CACHE_STALE_TIME } from '../../utils/react';
 * staleTime: CACHE_STALE_TIME.MEDIUM, // 30s
 * ```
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
// Types
// ============================================================================

/**
 * Configuration for creating a CDF query hook
 */
interface CDFQueryHookConfig<TData> {
  /** Query key for React Query caching */
  queryKey: string[];
  /** Query function that receives the SDK */
  queryFn: (sdk: CogniteClient) => Promise<TData>;
  /** Stale time in milliseconds */
  staleTime?: number;
  /** Refetch interval in milliseconds */
  refetchInterval?: number;
  /** Default value when data is undefined */
  defaultValue?: TData;
}

/**
 * Options that can be passed when using the hook
 */
interface CDFQueryHookOptions<TData> {
  /** Whether the query is enabled */
  enabled?: boolean;
  /** Override stale time */
  staleTime?: number;
  /** Override refetch interval */
  refetchInterval?: number;
  /** Additional query key parts */
  additionalQueryKey?: unknown[];
  /** onSuccess callback */
  onSuccess?: (data: TData) => void;
  /** onError callback */
  onError?: (error: Error) => void;
}

// ============================================================================
// SDK Hook
// ============================================================================

/**
 * Hook to access the CDF SDK with loading state
 *
 * @example
 * ```typescript
 * const { sdk, isLoading: authLoading } = useSDK();
 * if (authLoading) return <Loading />;
 * ```
 */
export function useSDK() {
  const sdk = useCogniteSdk();

  return {
    sdk,
    isLoading: false,
  };
}

// ============================================================================
// Query Hook Factory
// ============================================================================

/**
 * Creates a reusable React Query hook for CDF operations
 *
 * CRITICAL GOTCHAS:
 * 1. SDK Guard Inside queryFn - Always guard SDK inside queryFn, not just with enabled
 * 2. Race Conditions - enabled: !!sdk doesn't prevent SDK from becoming null mid-execution
 * 3. Loading States - Check both auth loading and query loading states
 *
 * @example
 * ```typescript
 * import { createCDFQueryHook, CACHE_STALE_TIME } from '../../utils/react';
 *
 * const useMyData = createCDFQueryHook({
 *   queryKey: ['myData'],
 *   queryFn: async (sdk) => {
 *     return await fetchAndUnwrapInstances<MyType>(sdk, viewRef);
 *   },
 *   staleTime: CACHE_STALE_TIME.MEDIUM,
 * });
 * ```
 */
export function createCDFQueryHook<TData>(
  config: CDFQueryHookConfig<TData>
): (options?: CDFQueryHookOptions<TData>) => UseQueryResult<TData, Error> {
  const {
    queryKey,
    queryFn,
    staleTime = CACHE_STALE_TIME.MEDIUM,
    refetchInterval,
    defaultValue,
  } = config;

  return function useCDFQuery(options: CDFQueryHookOptions<TData> = {}) {
    const sdk = useCogniteSdk();

    const finalQueryKey = options.additionalQueryKey
      ? [...queryKey, ...options.additionalQueryKey]
      : queryKey;

    const queryOptions: UseQueryOptions<TData, Error> = {
      queryKey: finalQueryKey,
      queryFn: async () => {
        // CRITICAL: Guard SDK inside queryFn
        // This is essential because `enabled: !!sdk` doesn't prevent
        // SDK from becoming null mid-execution
        if (!sdk) {
          throw new Error("SDK not available");
        }

        try {
          return await queryFn(sdk);
        } catch (error) {
          if (options.onError && error instanceof Error) {
            options.onError(error);
          }
          throw error;
        }
      },
      enabled: options.enabled !== false && !!sdk,
      staleTime: options.staleTime ?? staleTime,
      refetchInterval: options.refetchInterval ?? refetchInterval,
    };

    const result = useQuery<TData, Error>(queryOptions);

    // Apply default value if data is undefined
    if (defaultValue !== undefined && result.data === undefined && !result.isLoading) {
      return {
        ...result,
        data: defaultValue,
      } as UseQueryResult<TData, Error>;
    }

    return result;
  };
}

// ============================================================================
// Exports
// ============================================================================

export type { CDFQueryHookConfig, CDFQueryHookOptions };
