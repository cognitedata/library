import { getLimits } from "@/app-config";
import { retrieveTimeSeries } from "@/utils/cdf/cdm-helpers";
import { getCdmSpace } from "@/utils/cdf/cdm-views";
import { type InstanceRef, instanceKey } from "@/utils/cdf/data-sources/read-values";
import {
  type LatestFailures,
  type LatestReading,
  type TimeSeriesRef,
  readLatestDatapoints,
} from "@/utils/cdf/data-sources/time-series-latest";
import { viewKey } from "@/utils/cdf/data-sources/view-ref";
import { runWithPool } from "@/utils/cdf/dms-concurrency";
import type { ViewReference } from "@/utils/cdf/index";
import { createLogger } from "@/utils/logger";
import { useSDK } from "@/utils/react";
import type { CogniteClient } from "@cognite/sdk";
import { type QueryClient, useQueries } from "@tanstack/react-query";
import { useCallback, useMemo } from "react";

const log = createLogger("ts-latest");

/**
 * One cache entry per time series (space and externalId), shared by every reader of a latest value:
 * the chip, the time series card, the asset card's series rows, the Inspector and rule evaluation.
 * So a series shows the same value everywhere, and rules colour by the value the chip shows.
 */
export const TS_LATEST_REFRESH_MS = 30_000;
const TS_LATEST_STALE_MS = TS_LATEST_REFRESH_MS - 5_000;
const BATCH_WINDOW_MS = 10;

export function timeSeriesLatestQueryKey(ref: InstanceRef) {
  return ["ts-latest", ref.space, ref.externalId] as const;
}

type Pending = {
  ref: TimeSeriesRef;
  resolve: (reading: LatestReading | null) => void;
  reject: (error: Error) => void;
};

/**
 * Collects the series asked for within a few milliseconds and reads them in one go
 * (`readLatestDatapoints`). A series the node read finds nothing for is looked up in the time
 * series view once, for its classic id, and read again by that id (a series with no classic id is
 * remembered, so the 30 s refresh doesn't look it up again). A read that FAILS rejects for the
 * series it hit, so React Query records the error and retries; it is never "no value" (null).
 */
class LatestLoader {
  private queue: Pending[] = [];
  private timer: ReturnType<typeof setTimeout> | undefined;
  /** Series whose node has no classic id (or no node): not looked up again this session. */
  private readonly noClassicId = new Set<string>();

  constructor(
    private readonly client: CogniteClient,
    private readonly timeSeriesView: ViewReference
  ) {}

  load(ref: TimeSeriesRef): Promise<LatestReading | null> {
    return new Promise((resolve, reject) => {
      this.queue.push({ ref, resolve, reject });
      if (this.queue.length >= getLimits().tsLatestBatchMax) this.flush();
      else this.timer ??= setTimeout(() => this.flush(), BATCH_WINDOW_MS);
    });
  }

  private flush(): void {
    clearTimeout(this.timer);
    this.timer = undefined;
    const batch = this.queue;
    this.queue = [];
    if (batch.length > 0) void this.read(batch);
  }

  private async read(batch: Pending[]): Promise<void> {
    const refs = new Map<string, TimeSeriesRef>();
    for (const { ref } of batch)
      refs.set(instanceKey(ref), { ...refs.get(instanceKey(ref)), ...ref });
    let readings = new Map<string, LatestReading | null>();
    const failures: LatestFailures = { failedKeys: new Set() };
    try {
      readings = await readLatestDatapoints(this.client, [...refs.values()], failures);
      const misses = [...refs].filter(
        ([key, ref]) =>
          !readings.get(key) &&
          ref.id === undefined &&
          !ref.legacyExternalId &&
          !this.noClassicId.has(key)
      );
      if (misses.length > 0) {
        const { withIds, lookupFailed } = await this.withClassicIds(misses.map(([, ref]) => ref));
        if (lookupFailed) for (const [key] of misses) failures.failedKeys.add(key);
        else {
          const found = new Set(withIds.map(instanceKey));
          for (const [key] of misses) if (!found.has(key)) this.noClassicId.add(key);
        }
        if (withIds.length > 0) {
          const byId: LatestFailures = { failedKeys: new Set() };
          for (const [key, reading] of await readLatestDatapoints(this.client, withIds, byId)) {
            if (reading) {
              readings.set(key, reading);
              failures.failedKeys.delete(key);
            }
          }
          for (const key of byId.failedKeys) failures.failedKeys.add(key);
        }
      }
    } catch (error) {
      log.warn("Couldn't read latest values", error);
      for (const { reject } of batch) reject(new Error("Couldn't read latest values"));
      return;
    }
    for (const { ref, resolve, reject } of batch) {
      const key = instanceKey(ref);
      const reading = readings.get(key) ?? null;
      if (!reading && failures.failedKeys.has(key)) {
        reject(new Error(`Couldn't read the latest value of ${ref.externalId}`));
      } else resolve(reading);
    }
  }

  /** The classic ids of `refs`, from their nodes in the time series view (only those that have one). */
  private async withClassicIds(
    refs: TimeSeriesRef[]
  ): Promise<{ withIds: TimeSeriesRef[]; lookupFailed: boolean }> {
    const bySpace = new Map<string, string[]>();
    for (const ref of refs)
      bySpace.set(ref.space, [...(bySpace.get(ref.space) ?? []), ref.externalId]);
    let lookupFailed = false;
    const nodes = (
      await runWithPool([...bySpace], 2, ([space, ids]) =>
        retrieveTimeSeries(this.client, ids, space, this.timeSeriesView, () => {
          lookupFailed = true;
        })
      )
    ).flat();
    const withIds = nodes.flatMap((node) =>
      typeof node.id === "number" && node.externalId
        ? [{ space: node.space?.trim() || getCdmSpace(), externalId: node.externalId, id: node.id }]
        : []
    );
    return { withIds, lookupFailed };
  }
}

const loaders = new WeakMap<CogniteClient, Map<string, LatestLoader>>();

function loaderFor(client: CogniteClient, timeSeriesView: ViewReference): LatestLoader {
  let byView = loaders.get(client);
  if (!byView) {
    byView = new Map();
    loaders.set(client, byView);
  }
  const key = viewKey(timeSeriesView);
  let loader = byView.get(key);
  if (!loader) {
    loader = new LatestLoader(client, timeSeriesView);
    byView.set(key, loader);
  }
  return loader;
}

/** React Query options of one series' latest reading. */
export function latestReadingQueryOptions(
  client: CogniteClient,
  ref: TimeSeriesRef,
  timeSeriesView: ViewReference
) {
  return {
    queryKey: timeSeriesLatestQueryKey(ref),
    queryFn: () => loaderFor(client, timeSeriesView).load(ref),
    staleTime: TS_LATEST_STALE_MS,
    gcTime: 10 * 60 * 1000,
    refetchOnWindowFocus: false,
  };
}

/**
 * The latest readings of `refs` from the shared cache, fetching the ones that are missing or stale.
 * Rule evaluation reads through this, so it uses the very value the chip shows.
 */
export async function readLatestThroughCache(
  queryClient: QueryClient,
  client: CogniteClient,
  refs: ReadonlyArray<TimeSeriesRef>,
  timeSeriesView: ViewReference,
  failures?: LatestFailures
): Promise<Map<string, LatestReading | null>> {
  const entries = await Promise.all(
    refs.map(async (ref) => {
      const key = instanceKey(ref);
      try {
        const reading = await queryClient.fetchQuery(
          latestReadingQueryOptions(client, ref, timeSeriesView)
        );
        return [key, reading] as const;
      } catch {
        // A failed read is not "no value": report it, and give the last good reading if there is one.
        failures?.failedKeys.add(key);
        const last = queryClient.getQueryData<LatestReading | null>(timeSeriesLatestQueryKey(ref));
        return [key, last ?? null] as const;
      }
    })
  );
  return new Map(entries);
}

export type LatestReadings = {
  /** By `instanceKey` (space and externalId); null when the series has no value. */
  readings: ReadonlyMap<string, LatestReading | null>;
  status: "idle" | "pending" | "success" | "error";
  /** When the newest of the readings arrived (ms). */
  dataUpdatedAt: number;
};

/**
 * The latest readings of `refs`, refreshed every 30 s while anything shows them. Every reader of a
 * latest value uses this (or `readLatestThroughCache`), so all of them share one entry per series.
 */
export function useTimeSeriesLatestReadings(
  refs: ReadonlyArray<InstanceRef>,
  timeSeriesView: ViewReference
): LatestReadings {
  const { sdk } = useSDK();
  const unique = useMemo(() => {
    const out = new Map<string, InstanceRef>();
    for (const ref of refs) if (ref.space && ref.externalId) out.set(instanceKey(ref), ref);
    return [...out.values()];
  }, [refs]);
  const combine = useCallback(
    (
      results: Array<{
        data?: LatestReading | null;
        status: "pending" | "success" | "error";
        dataUpdatedAt: number;
      }>
    ): LatestReadings => {
      const readings = new Map<string, LatestReading | null>();
      let dataUpdatedAt = 0;
      let pending = false;
      let failed = false;
      results.forEach((result, index) => {
        const ref = unique[index];
        if (ref && result.data !== undefined) readings.set(instanceKey(ref), result.data);
        dataUpdatedAt = Math.max(dataUpdatedAt, result.dataUpdatedAt);
        if (result.status === "pending") pending = true;
        if (result.status === "error") failed = true;
      });
      const status =
        results.length === 0 ? "idle" : pending ? "pending" : failed ? "error" : "success";
      return { readings, status, dataUpdatedAt };
    },
    [unique]
  );
  return useQueries({
    queries: unique.map((ref) => ({
      ...latestReadingQueryOptions(sdk as CogniteClient, ref, timeSeriesView),
      enabled: Boolean(sdk),
      refetchInterval: TS_LATEST_REFRESH_MS,
    })),
    combine,
  });
}
