import { getHttpStatus } from "@/utils/cdf/dms-concurrency";

export function queryRetry(failureCount: number, error: unknown): boolean {
  const status = getHttpStatus(error);
  if (status === 401 || status === 403) return false;
  if (status === 429) return failureCount < 5;
  return failureCount < 3;
}

export function queryRetryDelay(attemptIndex: number): number {
  return Math.min(1000 * 2 ** attemptIndex + Math.random() * 1000, 30_000);
}

export const appQueryDefaultOptions = {
  queries: {
    staleTime: 5 * 60 * 1000,
    gcTime: 10 * 60 * 1000,
    retry: queryRetry,
    retryDelay: queryRetryDelay,
  },
} as const;
