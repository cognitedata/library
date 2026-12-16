import type { ViewReference } from "@/utils/cdf";
import { getHttpStatus, withDmsLeafRetry } from "@/utils/cdf/dms-concurrency";
import { createLogger } from "@/utils/logger";
import type { CogniteClient } from "@cognite/sdk";

const log = createLogger("view-probe");

export type ViewProbeOptions = {
  /** Name used in logs and for the DMS retry label. */
  label: string;
  /** After a failure other than a 404, the view counts as not deployed for this long, then is asked again. */
  retryAfterFailureMs: number;
  /** Run the read through the shared DMS leaf semaphore with its retries. */
  leafRetry?: boolean;
};

type Probe = { deployed: Promise<boolean>; retryAt?: number };

/**
 * Returns a check for whether one view version is deployed in the client's project, for features
 * that need a newer data model than the app requires. A definitive answer is remembered per client
 * for the session: the view was found, or the project says it is not there (an empty result or a
 * 404). Any other failure counts as "not deployed" for `retryAfterFailureMs`, then the view is
 * asked for again, so a passing error never switches a feature off for good.
 */
export function createViewProbe(
  view: ViewReference,
  options: ViewProbeOptions
): (client: CogniteClient) => Promise<boolean> {
  const probes = new WeakMap<CogniteClient, Probe>();
  const { space, externalId, version } = view;

  return (client) => {
    const known = probes.get(client);
    if (known && (known.retryAt === undefined || Date.now() < known.retryAt)) {
      return known.deployed;
    }
    // The byids API takes only these three fields; `type` makes it answer 400.
    const read = () => client.views.retrieve([{ space, externalId, version }]);
    const probe: Probe = {
      deployed: (options.leafRetry ? withDmsLeafRetry(options.label, read) : read())
        .then(({ items }) =>
          (items ?? []).some(
            (item) =>
              item.space === space && item.externalId === externalId && item.version === version
          )
        )
        .catch((error: unknown) => {
          if (getHttpStatus(error) !== 404) {
            probe.retryAt = Date.now() + options.retryAfterFailureMs;
            log.debug(`${options.label} check failed; treating it as not deployed for now`, error);
          }
          return false;
        }),
    };
    probes.set(client, probe);
    return probe.deployed;
  };
}
