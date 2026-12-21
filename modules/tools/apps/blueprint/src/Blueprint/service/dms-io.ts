import { type CDFNode, type ViewReference, paginateInstancesList } from "@/utils/cdf";
import type { DirectRelation } from "@/utils/cdf/blueprint-types";
import {
  deleteInstancesResilient,
  withDmsLeafRetry,
  withDmsRetry,
} from "@/utils/cdf/dms-concurrency";
import { createLogger } from "@/utils/logger";
import type { CogniteClient } from "@cognite/sdk";

const log = createLogger("dms-io");

export const DEFAULT_DMS_LIST_CAP = 50_000;

export type DmsListFilter = NonNullable<
  Parameters<CogniteClient["instances"]["list"]>[0]
>["filter"];
export type DmsDeleteItem = Parameters<CogniteClient["instances"]["delete"]>[0][number];
export type DmsListItem = Awaited<ReturnType<CogniteClient["instances"]["list"]>>["items"][number];

export type DmsEdgeItem = {
  space: string;
  externalId: string;
  startNode?: DirectRelation;
  endNode?: DirectRelation;
};

export const src = (view: ViewReference) => ({
  type: "view" as const,
  space: view.space,
  externalId: view.externalId,
  version: view.version,
});

export function chunk<T>(items: readonly T[], size: number): T[][] {
  if (items.length === 0 || size <= 0) return [];
  const out: T[][] = [];
  for (let i = 0; i < items.length; i += size) {
    out.push(items.slice(i, i + size));
  }
  return out;
}

function paginateCapped<T>(
  cap: number,
  label: string,
  fetchPage: (cursor: string | undefined) => Promise<{ items: T[]; nextCursor?: string }>
): Promise<T[]> {
  let seen = 0;
  return paginateInstancesList(async (cursor) => {
    const page = await fetchPage(cursor);
    const items = page.items ?? [];
    const remaining = cap - seen;
    if (remaining <= 0) {
      return { items: [], nextCursor: undefined };
    }
    if (items.length >= remaining) {
      seen += remaining;
      if (page.nextCursor || items.length > remaining) {
        log.warn(`Stopped ${label} at cap (${cap}); more items exist`);
      }
      return { items: items.slice(0, remaining), nextCursor: undefined };
    }
    seen += items.length;
    return { items, nextCursor: page.nextCursor };
  });
}

export async function listAll<T = DmsListItem>(
  client: CogniteClient,
  view: ViewReference | readonly ViewReference[],
  filter: DmsListFilter,
  options?: { cap?: number; limit?: number; label?: string; retry?: "leaf" | "dms" }
): Promise<T[]> {
  const views = Array.isArray(view) ? view : [view];
  const sources = views.map((v) => ({ source: src(v) }));
  const cap = options?.cap ?? DEFAULT_DMS_LIST_CAP;
  const limit = options?.limit ?? 1000;
  const label = options?.label ?? "list DMS nodes";
  const retry = options?.retry === "dms" ? withDmsRetry : withDmsLeafRetry;

  return paginateCapped<T>(cap, label, async (cursor) => {
    const page = await retry(label, () =>
      client.instances.list({
        instanceType: "node",
        sources,
        filter,
        limit,
        ...(cursor ? { cursor } : {}),
      })
    );
    return { items: (page.items ?? []) as T[], nextCursor: page.nextCursor };
  });
}

export type EdgeStartSelector =
  | DirectRelation
  | { in: DirectRelation[] }
  | { endIn: DirectRelation[] };

export async function listEdges<T = DmsEdgeItem>(
  client: CogniteClient,
  type: DirectRelation,
  start?: EdgeStartSelector,
  options?: { cap?: number; limit?: number; label?: string }
): Promise<T[]> {
  const typeFilter = { equals: { property: ["edge", "type"], value: type } };
  let filter: DmsListFilter;
  if (!start) {
    filter = typeFilter;
  } else if ("in" in start) {
    filter = {
      and: [typeFilter, { in: { property: ["edge", "startNode"], values: start.in } }],
    };
  } else if ("endIn" in start) {
    filter = {
      and: [typeFilter, { in: { property: ["edge", "endNode"], values: start.endIn } }],
    };
  } else {
    filter = {
      and: [{ equals: { property: ["edge", "startNode"], value: start } }, typeFilter],
    };
  }

  const cap = options?.cap ?? DEFAULT_DMS_LIST_CAP;
  const limit = options?.limit ?? 1000;
  const label = options?.label ?? `list ${type.externalId} edges`;

  return paginateCapped<T>(cap, label, async (cursor) => {
    const page = await withDmsLeafRetry(label, () =>
      client.instances.list({
        instanceType: "edge",
        filter,
        limit,
        ...(cursor ? { cursor } : {}),
      })
    );
    return { items: (page.items ?? []) as T[], nextCursor: page.nextCursor };
  });
}

export async function retrieveNodes<T = CDFNode>(
  client: CogniteClient,
  view: ViewReference | readonly ViewReference[],
  refs: readonly DirectRelation[],
  options?: { chunkSize?: number; label?: string }
): Promise<T[]> {
  if (refs.length === 0) return [];
  const views = Array.isArray(view) ? view : [view];
  const sources = views.map((v) => ({ source: src(v) }));
  const label = options?.label ?? "retrieve DMS nodes";
  const all: T[] = [];

  for (const batch of chunk(refs, options?.chunkSize ?? 1000)) {
    const res = await withDmsLeafRetry(label, () =>
      client.instances.retrieve({
        sources,
        items: batch.map((r) => ({
          externalId: r.externalId,
          space: r.space,
          instanceType: "node" as const,
        })),
      })
    );
    all.push(...((res.items ?? []) as T[]));
  }
  return all;
}

export async function deleteRefs(
  client: CogniteClient,
  items: DmsDeleteItem[],
  options?: { label?: string; batchSize?: number }
): Promise<void> {
  if (items.length === 0) return;
  await deleteInstancesResilient((batch) => client.instances.delete(batch), items, options);
}
