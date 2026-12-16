import { getCdmSpace } from "@/utils/cdf/cdm-views";
import { runWithPool, withDmsLeafRetry } from "@/utils/cdf/dms-concurrency";
import type { ViewReference } from "@/utils/cdf/index";
import { createLogger } from "@/utils/logger";
import type { CogniteClient } from "@cognite/sdk";

import { uniqueViews, viewKey } from "./view-ref";

const log = createLogger("data-sources");

const LIST_CHUNK = 100;
const LIST_PAGE_LIMIT = 1000;
const VIEW_CONCURRENCY = 3;

/** For one externalId: the spaces each view holds a node with data in, in view order. */
export type SpacesByView = ReadonlyArray<{ view: string; spaces: ReadonlyArray<string> }>;

async function spacesInView(
  client: CogniteClient,
  externalIds: ReadonlyArray<string>,
  view: ViewReference
): Promise<{ found: Map<string, string[]>; failed: boolean }> {
  const found = new Map<string, string[]>();
  let failed = false;
  for (let offset = 0; offset < externalIds.length; offset += LIST_CHUNK) {
    const chunk = externalIds.slice(offset, offset + LIST_CHUNK);
    let cursor: string | undefined;
    try {
      do {
        const page = await withDmsLeafRetry(`data-sources find spaces ${viewKey(view)}`, () =>
          client.instances.list({
            instanceType: "node",
            filter: {
              and: [
                { in: { property: ["node", "externalId"], values: chunk } },
                { hasData: [{ type: "view", ...view }] },
              ],
            },
            limit: LIST_PAGE_LIMIT,
            cursor,
          } as Parameters<CogniteClient["instances"]["list"]>[0])
        );
        for (const item of page.items ?? []) {
          const { externalId, space } = item as { externalId?: string; space?: string };
          if (!externalId || !space) continue;
          const spaces = found.get(externalId) ?? [];
          if (!spaces.includes(space)) spaces.push(space);
          found.set(externalId, spaces);
        }
        cursor = (page as { nextCursor?: string }).nextCursor ?? undefined;
      } while (cursor);
    } catch (error) {
      failed = true;
      log.warn(`[data-sources] Couldn't look up instance spaces in ${viewKey(view)}`, error);
    }
  }
  return { found, failed };
}

/**
 * For each externalId, the instance spaces every view in `views` holds a node with data in. Every
 * view is asked about every id (a few views at a time, all pages), so a stored space that only a
 * later view holds is still found. A view that fails is skipped and `complete` is false.
 */
export async function findInstanceSpaces(
  client: CogniteClient,
  externalIds: ReadonlyArray<string>,
  views: ReadonlyArray<ViewReference>
): Promise<{ spaces: Map<string, SpacesByView>; complete: boolean }> {
  const ids = [...new Set(externalIds.filter(Boolean))];
  const ordered = uniqueViews(views);
  const result = new Map<string, Array<{ view: string; spaces: string[] }>>();
  if (ids.length === 0 || ordered.length === 0) return { spaces: result, complete: true };
  const perView = await runWithPool(ordered, VIEW_CONCURRENCY, (view) =>
    spacesInView(client, ids, view)
  );
  ordered.forEach((view, index) => {
    for (const [externalId, spaces] of perView[index].found) {
      const list = result.get(externalId) ?? [];
      list.push({ view: viewKey(view), spaces: [...spaces].sort() });
      result.set(externalId, list);
    }
  });
  return { spaces: result, complete: perView.every((entry) => !entry.failed) };
}

/** A stored space older versions wrote when they didn't know the real one. */
export function isPlaceholderInstanceSpace(
  space: string | undefined,
  viewSpaces: ReadonlySet<string>
): boolean {
  const trimmed = space?.trim() ?? "";
  return !trimmed || trimmed === getCdmSpace() || viewSpaces.has(trimmed);
}

/**
 * The instance space to read a linked node from.
 * - The stored space, when any candidate view holds a node with data there (it is the link's
 *   identity, even when it equals a view's own space).
 * - Else the spaces of the first view (configured view first) that holds the node, sorted, preferring
 *   one that isn't a view's own space: every reader picks the same one.
 * - Else the stored space when it is a real one, else `cdf_cdm`.
 */
export function chooseInstanceSpace(
  storedSpace: string | undefined,
  found: SpacesByView | undefined,
  viewSpaces: ReadonlySet<string>
): { space: string; ambiguous: boolean } {
  const stored = storedSpace?.trim() ?? "";
  const byView = found ?? [];
  if (stored && byView.some((entry) => entry.spaces.includes(stored))) {
    return { space: stored, ambiguous: false };
  }
  const first = byView.find((entry) => entry.spaces.length > 0);
  if (first) {
    const sorted = [...first.spaces].sort();
    const preferred = sorted.filter((space) => !viewSpaces.has(space));
    const pool = preferred.length > 0 ? preferred : sorted;
    return { space: pool[0], ambiguous: pool.length > 1 };
  }
  if (stored && !isPlaceholderInstanceSpace(stored, viewSpaces)) {
    return { space: stored, ambiguous: false };
  }
  return { space: getCdmSpace(), ambiguous: false };
}

export type LinkedInstance = { externalId: string; storedSpace?: string };

/** Key for `resolveInstanceSpaces` results. */
export function instanceSpaceKey(externalId: string, storedSpace?: string): string {
  return `${storedSpace?.trim() ?? ""}\u0000${externalId}`;
}

/** Per-client session cache: `(views, stored space, externalId)` -> chosen space. */
const spaceCache = new WeakMap<CogniteClient, Map<string, Promise<string>>>();
const warnedAmbiguous = new Set<string>();

function cacheFor(client: CogniteClient): Map<string, Promise<string>> {
  let cache = spaceCache.get(client);
  if (!cache) {
    cache = new Map();
    spaceCache.set(client, cache);
  }
  return cache;
}

/**
 * Forgets cached spaces (all, or only those of `externalIds`). Called when a link changes, so a
 * node created or moved since is found again.
 */
export function forgetInstanceSpaces(
  client: CogniteClient,
  externalIds?: ReadonlyArray<string>
): void {
  if (!externalIds) {
    spaceCache.delete(client);
    return;
  }
  const cache = spaceCache.get(client);
  if (!cache) return;
  const ids = new Set(externalIds);
  for (const key of [...cache.keys()]) {
    const externalId = key.slice(key.lastIndexOf("\u0000") + 1);
    if (ids.has(externalId)) cache.delete(key);
  }
}

/**
 * Resolves the instance space of every linked node against `views` (configured view first), with
 * `chooseInstanceSpace`. Answers are cached for the session per `(views, stored space, externalId)`.
 * One warning per externalId that matches nodes in more than one space.
 */
export async function resolveInstanceSpaces(
  client: CogniteClient,
  instances: ReadonlyArray<LinkedInstance>,
  views: ReadonlyArray<ViewReference>
): Promise<Map<string, string>> {
  const ordered = uniqueViews(views);
  const viewsKey = ordered.map((view) => viewKey(view)).join("|");
  const viewSpaces = new Set(ordered.map((view) => view.space));
  const cache = cacheFor(client);
  const cacheKey = (instance: LinkedInstance) =>
    `${viewsKey}\u0001${instanceSpaceKey(instance.externalId, instance.storedSpace)}`;

  const toFind = new Map<string, LinkedInstance>();
  for (const instance of instances) {
    if (!instance.externalId) continue;
    const key = cacheKey(instance);
    if (!cache.has(key) && !toFind.has(key)) toFind.set(key, instance);
  }
  if (toFind.size > 0) {
    const lookup = findInstanceSpaces(
      client,
      [...toFind.values()].map((instance) => instance.externalId),
      ordered
    );
    for (const [key, instance] of toFind) {
      cache.set(
        key,
        lookup.then(
          ({ spaces: found, complete }) => {
            // An incomplete lookup is used once but not remembered.
            if (!complete) queueMicrotask(() => cache.delete(key));
            const spaces = found.get(instance.externalId);
            const choice = chooseInstanceSpace(instance.storedSpace, spaces, viewSpaces);
            if (choice.ambiguous && !warnedAmbiguous.has(instance.externalId)) {
              warnedAmbiguous.add(instance.externalId);
              log.warn(
                `[data-sources] ${instance.externalId} exists in several spaces; reading ${choice.space}`
              );
            }
            return choice.space;
          },
          () => {
            cache.delete(key);
            return chooseInstanceSpace(instance.storedSpace, undefined, viewSpaces).space;
          }
        )
      );
    }
  }

  const out = new Map<string, string>();
  for (const instance of instances) {
    if (!instance.externalId) continue;
    const key = instanceSpaceKey(instance.externalId, instance.storedSpace);
    if (out.has(key)) continue;
    const pending = cache.get(cacheKey(instance));
    if (pending) out.set(key, await pending);
  }
  return out;
}

/**
 * Where `view` holds each linked node: per instance (`instanceSpaceKey`), the stored space when the
 * view has the node there, else the view's first space for it (sorted, a space that isn't the view's
 * own preferred); undefined when the view has no data for it at all. A node can live in a different
 * space for each view, so this is asked per view. Cached per `(view, stored space, externalId)`.
 */
export async function resolveInstanceSpacesForView(
  client: CogniteClient,
  instances: ReadonlyArray<LinkedInstance>,
  view: ViewReference
): Promise<Map<string, string | undefined>> {
  const cache = cacheFor(client);
  const viewSpaces = new Set([view.space]);
  const cacheKey = (instance: LinkedInstance) =>
    `view:${viewKey(view)}\u0001${instanceSpaceKey(instance.externalId, instance.storedSpace)}`;

  const toFind = new Map<string, LinkedInstance>();
  for (const instance of instances) {
    if (!instance.externalId) continue;
    const key = cacheKey(instance);
    if (!cache.has(key) && !toFind.has(key)) toFind.set(key, instance);
  }
  if (toFind.size > 0) {
    const lookup = findInstanceSpaces(
      client,
      [...toFind.values()].map((instance) => instance.externalId),
      [view]
    );
    for (const [key, instance] of toFind) {
      cache.set(
        key,
        lookup.then(
          ({ spaces: found, complete }) => {
            if (!complete) queueMicrotask(() => cache.delete(key));
            const spaces = found.get(instance.externalId);
            if (!spaces?.some((entry) => entry.spaces.length > 0)) return "";
            return chooseInstanceSpace(instance.storedSpace, spaces, viewSpaces).space;
          },
          () => {
            cache.delete(key);
            return "";
          }
        )
      );
    }
  }

  const out = new Map<string, string | undefined>();
  for (const instance of instances) {
    if (!instance.externalId) continue;
    const key = instanceSpaceKey(instance.externalId, instance.storedSpace);
    if (out.has(key)) continue;
    const pending = cache.get(cacheKey(instance));
    if (pending) out.set(key, (await pending) || undefined);
  }
  return out;
}
