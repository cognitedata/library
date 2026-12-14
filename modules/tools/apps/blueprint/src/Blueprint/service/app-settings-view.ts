import type { ViewReference } from "@/utils/cdf";
import { APP_SETTINGS_VIEW, APP_SETTINGS_VIEW_V3 } from "@/utils/cdf/blueprint-views";
import { createViewProbe } from "@/utils/cdf/view-probe";
import type { CogniteClient } from "@cognite/sdk";

/** After a failed probe, settings are read through v2 for this long before the probe is tried again. */
const PROBE_RETRY_AFTER_FAILURE_MS = 15_000;

/** Whether AppSettings v3 (data model v10) is deployed in the project. */
export const isAppSettingsViewV3Deployed: (client: CogniteClient) => Promise<boolean> =
  createViewProbe(APP_SETTINGS_VIEW_V3, {
    label: "AppSettings v3",
    retryAfterFailureMs: PROBE_RETRY_AFTER_FAILURE_MS,
  });

/**
 * The view app settings are read through: v3 once it is deployed (it adds the file inspector and
 * asset card field lists), v2 until then.
 */
export async function resolveAppSettingsView(client: CogniteClient): Promise<ViewReference> {
  return (await isAppSettingsViewV3Deployed(client)) ? APP_SETTINGS_VIEW_V3 : APP_SETTINGS_VIEW;
}
