import type { ViewReference } from "@/utils/cdf";
import { BLUEPRINT_COMMENT_VIEW, BLUEPRINT_COMMENT_VIEW_V4 } from "@/utils/cdf/blueprint-views";
import { createViewProbe } from "@/utils/cdf/view-probe";
import type { CogniteClient } from "@cognite/sdk";

/** After a failed probe, comments use v3 for this long before the probe is tried again. */
const PROBE_RETRY_AFTER_FAILURE_MS = 15_000;

/**
 * Whether BlueprintComment v4 (data model v9 or later) is deployed in the project. A failed check
 * counts as "not deployed" for a moment, so comments keep working through v3.
 */
export const isCommentViewV4Deployed: (client: CogniteClient) => Promise<boolean> = createViewProbe(
  BLUEPRINT_COMMENT_VIEW_V4,
  {
    label: "BlueprintComment v4",
    retryAfterFailureMs: PROBE_RETRY_AFTER_FAILURE_MS,
  }
);

/** The view comment reads and writes go through: v4 once it is deployed, v3 until then. */
export async function resolveCommentView(client: CogniteClient): Promise<ViewReference> {
  return (await isCommentViewV4Deployed(client))
    ? BLUEPRINT_COMMENT_VIEW_V4
    : BLUEPRINT_COMMENT_VIEW;
}
