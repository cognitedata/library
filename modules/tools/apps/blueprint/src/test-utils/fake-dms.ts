import { createMockCogniteClient } from "@/test-utils/mockClient";
import type { CogniteClient } from "@cognite/sdk";
import { vi } from "vitest";

/**
 * Minimal stateful stand-in for the DMS instances API, for save/load round trips.
 * - upsert merges properties per view, rejects an edge whose start/end node doesn't exist (409,
 *   like DMS without autoCreateStartNodes), and logs every request.
 * - list/retrieve/delete work on the stored instances; query always fails (the service falls back).
 */
type Rel = { space: string; externalId: string };
type ViewRef = { space: string; externalId: string; version: string };
type Stored = {
  instanceType: "node" | "edge";
  space: string;
  externalId: string;
  views: Record<string, Record<string, unknown>>;
  type?: Rel;
  startNode?: Rel;
  endNode?: Rel;
};

type UpsertItem = {
  instanceType: "node" | "edge";
  space: string;
  externalId: string;
  sources?: Array<{ source: ViewRef; properties: Record<string, unknown> }>;
  type?: Rel;
  startNode?: Rel;
  endNode?: Rel;
};

export type UpsertLogEntry = { items: UpsertItem[] };

const viewKey = (v: ViewRef) => `${v.space}|${v.externalId}/${v.version}`;
const key = (space: string, externalId: string) => `${space}:${externalId}`;
const eq = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);

export class FakeDms {
  readonly store = new Map<string, Stored>();
  readonly upserts: UpsertLogEntry[] = [];
  readonly deletes: Array<Array<{ instanceType: string; space: string; externalId: string }>> = [];
  readonly rejected: string[] = [];
  /** Views `client.views.retrieve` knows about (anything else returns no items). */
  deployedViews = new Set<string>();
  viewsRetrieveThrows = false;
  viewRetrieveCalls = 0;
  client: CogniteClient;

  constructor() {
    this.client = createMockCogniteClient({ project: "test-project" });
    const instances = this.client.instances as unknown as Record<string, unknown>;
    instances.upsert = vi.fn(async (req: { items: UpsertItem[] }) => this.upsert(req.items));
    instances.delete = vi.fn(
      async (items: Array<{ instanceType: string; space: string; externalId: string }>) => {
        this.deletes.push(items);
        for (const i of items) this.store.delete(key(i.space, i.externalId));
        return {};
      }
    );
    instances.retrieve = vi.fn(
      async (req: {
        sources?: Array<{ source: ViewRef }>;
        items: Array<{ space: string; externalId: string }>;
      }) => ({
        items: req.items
          .map((i) => this.store.get(key(i.space, i.externalId)))
          .filter((s): s is Stored => Boolean(s))
          .map((s) =>
            this.render(
              s,
              req.sources?.map((x) => x.source)
            )
          ),
      })
    );
    instances.list = vi.fn(
      async (req: {
        instanceType?: "node" | "edge";
        sources?: Array<{ source: ViewRef }>;
        filter?: unknown;
        limit?: number;
      }) => {
        const views = req.sources?.map((x) => x.source);
        const items = [...this.store.values()]
          .filter((s) => s.instanceType === (req.instanceType ?? "node"))
          .filter((s) => !views?.length || views.every((v) => s.views[viewKey(v)]))
          .filter((s) => this.matches(s, req.filter))
          .map((s) => this.render(s, views));
        return { items, nextCursor: undefined };
      }
    );
    instances.query = vi.fn(async () => {
      throw new Error("query unavailable in fake");
    });
    this.client.views.retrieve = vi.fn(async (refs: ViewRef[]) => {
      this.viewRetrieveCalls += 1;
      if (this.viewsRetrieveThrows) throw new Error("views unavailable");
      return {
        items: refs.filter((r) => this.deployedViews.has(viewKey(r))).map((r) => ({ ...r })),
      };
    }) as never;
  }

  upsert(items: UpsertItem[]) {
    this.upserts.push({ items: structuredClone(items) });
    const incomingNodes = new Set(
      items.filter((i) => i.instanceType === "node").map((i) => key(i.space, i.externalId))
    );
    for (const item of items) {
      if (item.instanceType !== "edge") continue;
      for (const [label, end] of [
        ["start", item.startNode],
        ["end", item.endNode],
      ] as const) {
        if (!end) continue;
        const k = key(end.space, end.externalId);
        if (!this.store.has(k) && !incomingNodes.has(k)) {
          const message = `Edge ${item.externalId}: ${label} node ${end.externalId} does not exist`;
          this.rejected.push(message);
          throw Object.assign(new Error(message), { status: 409, code: 409 });
        }
      }
    }
    for (const item of items) {
      const k = key(item.space, item.externalId);
      const stored: Stored = this.store.get(k) ?? {
        instanceType: item.instanceType,
        space: item.space,
        externalId: item.externalId,
        views: {},
      };
      if (item.instanceType === "edge") {
        stored.type = item.type;
        stored.startNode = item.startNode;
        stored.endNode = item.endNode;
      }
      for (const src of item.sources ?? []) {
        const vk = viewKey(src.source);
        const merged = { ...(stored.views[vk] ?? {}) };
        for (const [p, v] of Object.entries(src.properties)) {
          if (v === null || v === undefined) delete merged[p];
          else merged[p] = structuredClone(v);
        }
        stored.views[vk] = merged;
      }
      this.store.set(k, stored);
    }
    return { items: [] };
  }

  private render(s: Stored, views?: ViewRef[]) {
    const properties: Record<string, Record<string, unknown>> = {};
    for (const v of views ?? []) {
      const props = s.views[viewKey(v)];
      if (!props) continue;
      properties[v.space] = {
        ...(properties[v.space] ?? {}),
        [`${v.externalId}/${v.version}`]: structuredClone(props),
      };
    }
    return {
      instanceType: s.instanceType,
      space: s.space,
      externalId: s.externalId,
      createdTime: 1,
      lastUpdatedTime: 1,
      properties,
      ...(s.type ? { type: s.type } : {}),
      ...(s.startNode ? { startNode: s.startNode } : {}),
      ...(s.endNode ? { endNode: s.endNode } : {}),
    };
  }

  private valueAt(s: Stored, path: string[]): unknown {
    if (path[0] === "node" || path[0] === "edge") {
      const field = path[1] as keyof Stored;
      return s[field];
    }
    const [space, vk, prop] = path;
    const [ext, ver] = vk.split("/");
    return s.views[viewKey({ space, externalId: ext, version: ver })]?.[prop];
  }

  private matches(s: Stored, filter: unknown): boolean {
    if (!filter) return true;
    const f = filter as Record<string, never>;
    if ("and" in f) return (f.and as unknown[]).every((x) => this.matches(s, x));
    if ("or" in f) return (f.or as unknown[]).some((x) => this.matches(s, x));
    if ("not" in f) return !this.matches(s, f.not);
    if ("equals" in f) {
      const { property, value } = f.equals as { property: string[]; value: unknown };
      return eq(this.valueAt(s, property), value);
    }
    if ("in" in f) {
      const { property, values } = f.in as { property: string[]; values: unknown[] };
      const v = this.valueAt(s, property);
      return values.some((x) => eq(x, v));
    }
    if ("exists" in f) {
      const { property } = f.exists as { property: string[] };
      const v = this.valueAt(s, property);
      return v !== undefined && v !== null;
    }
    if ("prefix" in f) {
      const { property, value } = f.prefix as { property: string[]; value: string };
      return String(this.valueAt(s, property) ?? "").startsWith(value);
    }
    return true;
  }

  nodes(view?: string): Stored[] {
    return [...this.store.values()].filter(
      (s) =>
        s.instanceType === "node" &&
        (!view || Object.keys(s.views).some((k) => k.includes(`|${view}/`)))
    );
  }
  edges(typeExternalId?: string): Stored[] {
    return [...this.store.values()].filter(
      (s) => s.instanceType === "edge" && (!typeExternalId || s.type?.externalId === typeExternalId)
    );
  }
  upsertedItems(): UpsertItem[] {
    return this.upserts.flatMap((u) => u.items);
  }
  /** Upserted items that are not BlueprintUser housekeeping. */
  upsertedBlueprintItems(): UpsertItem[] {
    return this.upsertedItems().filter(
      (i) => !i.sources?.some((s) => s.source.externalId === "BlueprintUser")
    );
  }
  resetLogs() {
    this.upserts.length = 0;
    this.deletes.length = 0;
    this.rejected.length = 0;
    this.viewRetrieveCalls = 0;
  }
}

export { viewKey };
