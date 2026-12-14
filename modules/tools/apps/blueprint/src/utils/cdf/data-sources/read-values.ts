import { withDmsLeafRetry } from "@/utils/cdf/dms-concurrency";
import type { ViewReference } from "@/utils/cdf/index";
import { createLogger } from "@/utils/logger";
import type { CogniteClient } from "@cognite/sdk";

import { uniqueViews, viewKey } from "./view-ref";

const log = createLogger("data-sources");

/** One view's properties of one node, exactly as DMS returned them (no metadata keys added). */
export type ViewValues = Readonly<Record<string, unknown>>;

export type InstanceRef = { space: string; externalId: string };

/** Collects the views a bulk read could not read (see `readViewValuesBulk`). */
export type ReadFailures = { failedViews: Set<string> };

export function instanceKey(ref: InstanceRef): string {
  return `${ref.space}\u0000${ref.externalId}`;
}

const RETRIEVE_CHUNK = 1000;
/** Result sets per Query API call; DMS reads every view separately, so a bad view only drops itself. */
const QUERY_VIEWS_PER_CALL = 25;

type RawNode = {
  space?: string;
  externalId?: string;
  properties?: Record<string, Record<string, Record<string, unknown>>>;
};

function viewBucket(node: RawNode, view: ViewReference): Record<string, unknown> | undefined {
  return node.properties?.[view.space]?.[`${view.externalId}/${view.version}`];
}

/**
 * Reads many nodes through each view separately: one `instances.retrieve` per view, instance space
 * and 1000 nodes. Only nodes with data in a view come back for it. A request that fails drops only
 * its own view and nodes (logged).
 */
export async function readViewValuesBulk(
  client: CogniteClient,
  views: ReadonlyArray<ViewReference>,
  instances: ReadonlyArray<InstanceRef>,
  report?: ReadFailures
): Promise<Map<string, Map<string, ViewValues>>> {
  const out = new Map<string, Map<string, ViewValues>>();
  const bySpace = new Map<string, string[]>();
  for (const ref of instances) {
    if (!ref.space || !ref.externalId) continue;
    const list = bySpace.get(ref.space) ?? [];
    if (!list.includes(ref.externalId)) list.push(ref.externalId);
    bySpace.set(ref.space, list);
  }
  const jobs: Array<Promise<void>> = [];
  for (const view of uniqueViews(views)) {
    const key = viewKey(view);
    const perView = new Map<string, ViewValues>();
    out.set(key, perView);
    for (const [space, ids] of bySpace) {
      for (let offset = 0; offset < ids.length; offset += RETRIEVE_CHUNK) {
        const chunk = ids.slice(offset, offset + RETRIEVE_CHUNK);
        jobs.push(
          withDmsLeafRetry(`data-sources read ${key} (${chunk.length})`, () =>
            client.instances.retrieve({
              sources: [{ source: { type: "view", ...view } }],
              items: chunk.map((externalId) => ({
                instanceType: "node" as const,
                space,
                externalId,
              })),
            })
          ).then(
            (response) => {
              for (const node of (response.items ?? []) as RawNode[]) {
                const values = viewBucket(node, view);
                if (!values || !node.externalId) continue;
                perView.set(
                  instanceKey({ space: node.space ?? space, externalId: node.externalId }),
                  values
                );
              }
            },
            (error: unknown) => {
              log.warn(
                `[data-sources] Couldn't read ${chunk.length} node(s) in ${space} through ${key}`,
                error
              );
              // A confirmed bad request stays "no value"; anything else (429, 5xx, network) is retried.
              const status = (error as { status?: unknown } | null)?.status;
              if (report && status !== 400 && status !== 422) report.failedViews.add(key);
            }
          )
        );
      }
    }
  }
  await Promise.all(jobs);
  return out;
}

async function readOneThroughEachView(
  client: CogniteClient,
  ref: InstanceRef,
  views: ReadonlyArray<ViewReference>
): Promise<Map<string, ViewValues>> {
  const out = new Map<string, ViewValues>();
  const settled = await Promise.allSettled(
    views.map((view) =>
      withDmsLeafRetry(`data-sources read ${viewKey(view)}`, () =>
        client.instances.retrieve({
          sources: [{ source: { type: "view", ...view } }],
          items: [{ instanceType: "node" as const, ...ref }],
        })
      ).then((response) => {
        const node = (response.items ?? [])[0] as RawNode | undefined;
        const values = node ? viewBucket(node, view) : undefined;
        if (values) out.set(viewKey(view), values);
      })
    )
  );
  for (const [index, result] of settled.entries()) {
    if (result.status === "rejected") {
      log.warn(
        `[data-sources] Couldn't read ${ref.externalId} through ${viewKey(views[index])}`,
        result.reason
      );
    }
  }
  return out;
}

/**
 * Reads one node through every view in `views` and returns the values of the views that hold data
 * for it. Uses one Query API call per 25 views (a `hasData` result set per view); if a call fails,
 * its views are read one by one, so one bad view never hides the others.
 */
export async function readInstanceAcrossViews(
  client: CogniteClient,
  ref: InstanceRef,
  views: ReadonlyArray<ViewReference>
): Promise<Map<string, ViewValues>> {
  const out = new Map<string, ViewValues>();
  const all = uniqueViews(views);
  if (!ref.space || !ref.externalId || all.length === 0) return out;
  for (let offset = 0; offset < all.length; offset += QUERY_VIEWS_PER_CALL) {
    const chunk = all.slice(offset, offset + QUERY_VIEWS_PER_CALL);
    const withSets: Record<string, unknown> = {};
    const selectSets: Record<string, unknown> = {};
    chunk.forEach((view, index) => {
      withSets[`v${index}`] = {
        nodes: {
          filter: {
            and: [
              { equals: { property: ["node", "space"], value: ref.space } },
              { equals: { property: ["node", "externalId"], value: ref.externalId } },
              { hasData: [{ type: "view", ...view }] },
            ],
          },
        },
        limit: 1,
      };
      selectSets[`v${index}`] = {
        sources: [{ source: { type: "view", ...view }, properties: ["*"] }],
      };
    });
    try {
      const response = await withDmsLeafRetry(
        `data-sources query ${ref.externalId} (${chunk.length} views)`,
        () =>
          client.instances.query({ with: withSets, select: selectSets } as Parameters<
            CogniteClient["instances"]["query"]
          >[0])
      );
      const items = (response as { items?: Record<string, RawNode[]> }).items ?? {};
      chunk.forEach((view, index) => {
        const node = items[`v${index}`]?.[0];
        const values = node ? viewBucket(node, view) : undefined;
        if (values) out.set(viewKey(view), values);
      });
    } catch (error) {
      log.warn(
        `[data-sources] Query across ${chunk.length} views failed for ${ref.externalId}; reading them one by one`,
        error
      );
      for (const [key, values] of await readOneThroughEachView(client, ref, chunk))
        out.set(key, values);
    }
  }
  return out;
}
