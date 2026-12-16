import { BLUEPRINT_SPACE } from "@/utils/cdf/blueprint-views";
import { createViewProbe } from "@/utils/cdf/view-probe";
import type { CogniteClient } from "@cognite/sdk";

export const sheetCopyView = {
  type: "view",
  space: BLUEPRINT_SPACE,
  externalId: "BlueprintSheetCopy",
  version: "v1",
} as const;

/** How long a probe that failed for an unknown reason is trusted before asking again. */
export const SHEET_COPY_PROBE_RETRY_MS = 60_000;

/**
 * Whether the BlueprintSheetCopy view is deployed. A found or missing view (empty result or 404)
 * is remembered for the session; any other failure only holds for a minute.
 */
export const sheetCopiesEnabled: (client: CogniteClient) => Promise<boolean> = createViewProbe(
  sheetCopyView,
  { label: "sheet copy view", retryAfterFailureMs: SHEET_COPY_PROBE_RETRY_MS, leafRetry: true }
);
