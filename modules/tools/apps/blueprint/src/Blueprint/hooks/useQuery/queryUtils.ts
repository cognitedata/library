import type { CogniteClient } from "@cognite/sdk";

/** Default stale time for Blueprint React Query hooks (5 minutes). */
export const BLUEPRINT_QUERY_STALE_TIME = 5 * 60 * 1000;

/** Use inside queryFn — `enabled: !!sdk` does not prevent sdk becoming null mid-flight. */
export function requireSdk(sdk: CogniteClient | undefined): CogniteClient {
  if (!sdk) {
    throw new Error("SDK not available");
  }
  return sdk;
}

/** Guard for hooks that depend on BlueprintService from context. */
export function requireBlueprintService<T extends object>(
  blueprintService: T | undefined | null
): T {
  if (!blueprintService) {
    throw new Error("Blueprint service not available");
  }
  return blueprintService;
}
