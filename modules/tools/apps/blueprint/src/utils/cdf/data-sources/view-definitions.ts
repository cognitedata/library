import {
  type PropertyCategory,
  categorizeViewProperty,
} from "@/Blueprint/utils/view-property-category";
import { withDmsLeafRetry } from "@/utils/cdf/dms-concurrency";
import type { ViewReference } from "@/utils/cdf/index";
import { createLogger } from "@/utils/logger";
import type { CogniteClient } from "@cognite/sdk";

import { type ResourceKind, kindFromViewChain } from "./view-kind";
import { uniqueViews, viewKey } from "./view-ref";

const log = createLogger("data-sources");

/** One property of a view, as the catalog knows it. */
export type SourceProperty = {
  identifier: string;
  displayName?: string;
  category: PropertyCategory;
  /** `space:externalId.property` of the container property behind it; undefined for connections. */
  containerProperty?: string;
};

/** A view's definition, reduced to what readers need. */
export type SourceViewDefinition = {
  ref: ViewReference;
  name?: string;
  /** Every view this one implements, directly or through others (any depth). */
  implementsChain: ViewReference[];
  kind?: ResourceKind;
  properties: SourceProperty[];
};

type RawViewDefinition = {
  space: string;
  externalId: string;
  version: string;
  name?: string | null;
  implements?: Array<{ space: string; externalId: string; version: string }> | null;
  properties?: Record<string, unknown> | null;
};

const VIEW_RETRIEVE_CHUNK = 100;

/** A definition read that failed for a reason other than a bad view (never cached). */
const READ_FAILED = Symbol("read-failed");

/** Filled in by readers that were asked to say whether every read worked. */
export type ReadReport = { incomplete: boolean };

/** Per-client session caches; a missing view is cached as null. */
const definitionCache = new WeakMap<
  CogniteClient,
  Map<string, Promise<RawViewDefinition | null | typeof READ_FAILED>>
>();
const warned = new Set<string>();

function warnOnce(key: string, message: string, detail?: unknown): void {
  if (warned.has(key)) return;
  warned.add(key);
  log.warn(`[data-sources] ${message}`, detail);
}

function cacheFor<T>(
  store: WeakMap<CogniteClient, Map<string, T>>,
  client: CogniteClient
): Map<string, T> {
  let map = store.get(client);
  if (!map) {
    map = new Map();
    store.set(client, map);
  }
  return map;
}

function toSourceProperty(identifier: string, def: unknown): SourceProperty {
  const d = (def ?? {}) as {
    name?: unknown;
    container?: { space?: string; externalId?: string };
    containerPropertyIdentifier?: string;
  };
  const container =
    d.container?.space && d.container.externalId && d.containerPropertyIdentifier
      ? `${d.container.space}:${d.container.externalId}.${d.containerPropertyIdentifier}`
      : undefined;
  return {
    identifier,
    displayName: typeof d.name === "string" && d.name.trim() ? d.name.trim() : undefined,
    category: categorizeViewProperty(def),
    containerProperty: container,
  };
}

function isBadRequest(error: unknown): boolean {
  const status = (error as { status?: unknown } | null)?.status;
  return status === 400 || status === 422;
}

/**
 * Asks DMS for `chunk`. A 400 means one of them is malformed or unknown: the chunk is split in two
 * and each half asked again, until the bad view is alone; it is then remembered as missing for the
 * session. Any other failure isn't remembered, so the next call tries again.
 */
async function fetchChunk(
  client: CogniteClient,
  chunk: ViewReference[]
): Promise<Map<string, RawViewDefinition | null>> {
  const out = new Map<string, RawViewDefinition | null>();
  try {
    const response = await withDmsLeafRetry(`data-sources views.retrieve (${chunk.length})`, () =>
      client.views.retrieve(chunk, { includeInheritedProperties: true })
    );
    const items = (response.items ?? []) as RawViewDefinition[];
    for (const view of chunk) {
      out.set(
        viewKey(view),
        items.find(
          (item) =>
            item.space === view.space &&
            item.externalId === view.externalId &&
            item.version === view.version
        ) ?? null
      );
    }
    return out;
  } catch (error) {
    if (isBadRequest(error) && chunk.length > 1) {
      const middle = Math.ceil(chunk.length / 2);
      const [left, right] = await Promise.all([
        fetchChunk(client, chunk.slice(0, middle)),
        fetchChunk(client, chunk.slice(middle)),
      ]);
      return new Map([...left, ...right]);
    }
    const key = viewKey(chunk[0]);
    warnOnce(
      `retrieve:${chunk.map((view) => viewKey(view)).join(",")}`,
      `Couldn't read view ${chunk.length === 1 ? key : `${chunk.length} views`}`,
      error
    );
    if (isBadRequest(error)) {
      out.set(key, null);
      return out;
    }
    throw error;
  }
}

/**
 * Raw definitions for `views` (with inherited properties). A view that doesn't exist or can't be read
 * resolves to null. Results are cached for the session; a request that failed for another reason
 * than a bad view is tried again on the next call.
 */
async function retrieveRawDefinitions(
  client: CogniteClient,
  views: ViewReference[],
  report?: ReadReport
): Promise<Map<string, RawViewDefinition | null>> {
  const cache = cacheFor(definitionCache, client);
  const missing = uniqueViews(views).filter((view) => !cache.has(viewKey(view)));
  for (let offset = 0; offset < missing.length; offset += VIEW_RETRIEVE_CHUNK) {
    const chunk = missing.slice(offset, offset + VIEW_RETRIEVE_CHUNK);
    const request = fetchChunk(client, chunk);
    for (const view of chunk) {
      const key = viewKey(view);
      cache.set(
        key,
        request.then(
          (found) => found.get(key) ?? null,
          () => {
            // Don't remember a failed request: the next build tries again.
            cache.delete(key);
            return READ_FAILED;
          }
        )
      );
    }
  }
  const out = new Map<string, RawViewDefinition | null>();
  for (const view of uniqueViews(views)) {
    const key = viewKey(view);
    const found = await (cache.get(key) ?? Promise.resolve(null));
    if (found === READ_FAILED) {
      if (report) report.incomplete = true;
      out.set(key, null);
    } else {
      out.set(key, found);
    }
  }
  return out;
}

/** Every view `root` implements, following `implements` to any depth (cycles stop). */
async function implementsChainOf(
  client: CogniteClient,
  root: RawViewDefinition,
  report?: ReadReport
): Promise<ViewReference[]> {
  const chain: ViewReference[] = [];
  const seen = new Set<string>([viewKey(root)]);
  let frontier: ViewReference[] = uniqueViews(root.implements ?? []);
  while (frontier.length > 0) {
    const next: ViewReference[] = [];
    const fresh = frontier.filter((view) => !seen.has(viewKey(view)));
    for (const view of fresh) {
      seen.add(viewKey(view));
      chain.push(view);
    }
    // CDM base views end the walk: their parents never change a kind.
    const toExpand = fresh.filter((view) => !kindFromViewChain([view]));
    if (toExpand.length === 0) break;
    const defs = await retrieveRawDefinitions(client, toExpand, report);
    for (const def of defs.values()) {
      if (def) next.push(...(def.implements ?? []));
    }
    frontier = uniqueViews(next);
  }
  return chain;
}

/**
 * Definitions of `views`, in the same order, each with its kind (from itself and what it
 * implements). Views that don't exist or can't be read are left out.
 */
export async function loadViewDefinitions(
  client: CogniteClient,
  views: ReadonlyArray<ViewReference>,
  report?: ReadReport
): Promise<SourceViewDefinition[]> {
  const refs = uniqueViews(views);
  if (refs.length === 0) return [];
  const raw = await retrieveRawDefinitions(client, refs, report);
  const out: SourceViewDefinition[] = [];
  for (const ref of refs) {
    const def = raw.get(viewKey(ref));
    if (!def) {
      warnOnce(
        `missing:${viewKey(ref)}`,
        `View ${viewKey(ref)} is missing or not readable; it is skipped`
      );
      continue;
    }
    const chain = await implementsChainOf(client, def, report);
    const kind = kindFromViewChain([ref, ...chain]);
    out.push({
      ref,
      name: def.name ?? undefined,
      implementsChain: chain,
      kind,
      properties: Object.entries(def.properties ?? {})
        .map(([identifier, propDef]) => toSourceProperty(identifier, propDef))
        .sort((a, b) => a.identifier.localeCompare(b.identifier)),
    });
  }
  return out;
}

const LIST_PAGE_LIMIT = 1000;
const LIST_MAX_PAGES = 10;

/** Per-client session cache of the project's view list (one paged `views.list`). */
const listCache = new WeakMap<CogniteClient, Promise<ViewListResult>>();

type ViewListResult = { definitions: SourceViewDefinition[]; complete: boolean };

async function listRawViews(client: CogniteClient): Promise<RawViewDefinition[]> {
  const items: RawViewDefinition[] = [];
  let cursor: string | undefined;
  for (let page = 0; page < LIST_MAX_PAGES; page += 1) {
    const response = (await withDmsLeafRetry("data-sources views.list", () =>
      client.views.list({
        limit: LIST_PAGE_LIMIT,
        cursor,
        includeInheritedProperties: true,
        allVersions: false,
        includeGlobal: true,
      } as Parameters<CogniteClient["views"]["list"]>[0])
    )) as { items?: RawViewDefinition[]; nextCursor?: string } | undefined;
    items.push(...(response?.items ?? []));
    cursor = response?.nextCursor ?? undefined;
    if (!cursor) break;
  }
  return items;
}

/**
 * The latest version of every view the project can see, with inherited properties, each with the
 * views it implements (followed to any depth inside the list). Read once per session, and only when
 * a rule names a property its own view doesn't define (to find the views that extend it). A failed
 * read is not remembered and gives an empty list.
 */
export async function listViewDefinitions(client: CogniteClient): Promise<SourceViewDefinition[]> {
  return (await listViewDefinitionsWithStatus(client)).definitions;
}

/** `listViewDefinitions` that also says whether the list was read (`complete: false` = it failed). */
export function listViewDefinitionsWithStatus(client: CogniteClient): Promise<ViewListResult> {
  const cached = listCache.get(client);
  if (cached) return cached;
  const pending = listRawViews(client).then(
    (raw): ViewListResult => {
      const byKey = new Map(raw.map((def) => [viewKey(def), def]));
      const definitions = raw.map((def): SourceViewDefinition => {
        const chain: ViewReference[] = [];
        const seen = new Set<string>([viewKey(def)]);
        let frontier = uniqueViews(def.implements ?? []);
        while (frontier.length > 0) {
          const next: ViewReference[] = [];
          for (const view of frontier) {
            if (seen.has(viewKey(view))) continue;
            seen.add(viewKey(view));
            chain.push(view);
            next.push(...(byKey.get(viewKey(view))?.implements ?? []));
          }
          frontier = uniqueViews(next);
        }
        const ref = { space: def.space, externalId: def.externalId, version: def.version };
        return {
          ref,
          name: def.name ?? undefined,
          implementsChain: chain,
          kind: kindFromViewChain([ref, ...chain]),
          properties: Object.entries(def.properties ?? {})
            .map(([identifier, propDef]) => toSourceProperty(identifier, propDef))
            .sort((a, b) => a.identifier.localeCompare(b.identifier)),
        };
      });
      return { definitions, complete: true };
    },
    (error: unknown): ViewListResult => {
      listCache.delete(client);
      warnOnce("list-views", "Couldn't list the project's views", error);
      return { definitions: [], complete: false };
    }
  );
  listCache.set(client, pending);
  return pending;
}

/** Test helper: forget every cached definition. */
export function resetViewDefinitionCachesForTests(client: CogniteClient): void {
  definitionCache.delete(client);
  listCache.delete(client);
  warned.clear();
}
