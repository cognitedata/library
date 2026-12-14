import type { CogniteClient } from "@cognite/sdk";

/**
 * A stub CogniteClient that replays recorded SDK calls. Used by the compatibility suite
 * (`COMPAT_FIXTURES_DIR`) to run real services against exported data without a network.
 *
 * - Reads answer with the recorded result, matched by call path and deep-equal arguments.
 *   Several identical calls are answered in recorded order; once the recording runs out the last
 *   answer repeats (and is counted in `stats.repeated`).
 * - A read with no recording throws, so a changed call pattern is visible instead of silently empty.
 *   One exception: an edge existence check (an edge list with `limit: 1` filtered on edge type and
 *   `endNode in [...]`) is answered from the edges of that type the recording returned
 *   (`answerEdgeExistsFromRecording`), so a check added after an export was taken still replays.
 * - Writes never reach a network. `instances.upsert` of BlueprintUser nodes is answered with a
 *   fake success (those are refused for real in the export). Any other write is captured in
 *   `writes` and either rejected (default) or, in `capture` mode, answered with a fake success.
 */

export type RecordedCall = {
  path: string;
  args: unknown;
  result?: unknown;
  error?: { name?: string; message?: string; status?: number };
};

export type CapturedWrite = { path: string; args: unknown };

export type WriteMode = "reject" | "capture";

/**
 * What a read with no recording does: `throw` (the default, so drift is visible) or answer with an
 * empty result, for the steps of a save that the export never ran.
 */
export type UnrecordedReadMode = "throw" | "empty";

export type ReplayStats = {
  matched: number;
  repeated: number;
  /** Unrecorded BlueprintUser lookups, answered with "not found". */
  userLookups: number;
  /** Unrecorded edge existence checks, answered from the recorded edges. */
  derived: number;
  /** Read calls with no recording, as `path` + canonical arguments (never answered). */
  unmatched: Array<{ path: string; args: unknown }>;
};

export type ReplayClient = {
  client: CogniteClient;
  stats: ReplayStats;
  /** Every write attempted, except the answered BlueprintUser upserts. */
  writes: CapturedWrite[];
  /** BlueprintUser upserts answered with a fake success. */
  userNodeUpserts: CapturedWrite[];
  setWriteMode(mode: WriteMode): void;
  setUnrecordedReadMode(mode: UnrecordedReadMode): void;
};

/** A read without customer values: its path, the kind of instance, view and edge type it names. */
export function describeRead(path: string, args: unknown): string {
  const request = (Array.isArray(args) ? args[0] : args) as
    | {
        instanceType?: string;
        sources?: Array<{ source?: { externalId?: string } }>;
        filter?: unknown;
      }
    | undefined;
  const view = request?.sources?.[0]?.source?.externalId;
  const edgeType = /"edge","type"\],"value":\{[^}]*?"externalId":"([^"]+)"/.exec(
    canonicalJson(request?.filter)
  )?.[1];
  return [path, request?.instanceType, view, edgeType].filter(Boolean).join(" ");
}

const WRITE_METHODS = new Set([
  "upsert",
  "delete",
  "upload",
  "create",
  "update",
  "insert",
  "updateAssets",
  "multipartUploadSession",
]);

type EdgeRef = { space?: string; externalId?: string };
type RecordedEdge = { type?: EdgeRef; endNode?: EdgeRef };

/** The edge type and end nodes of an existence check (`limit: 1`, type + `endNode in`), if it is one. */
function edgeExistsCheck(args: unknown): { type: EdgeRef; endNodes: EdgeRef[] } | undefined {
  const request = (Array.isArray(args) ? args[0] : args) as
    | { instanceType?: string; limit?: number; cursor?: unknown; filter?: unknown }
    | undefined;
  if (request?.instanceType !== "edge" || request.limit !== 1 || request.cursor) return undefined;
  const and = (request.filter as { and?: unknown[] } | undefined)?.and;
  if (!Array.isArray(and) || and.length !== 2) return undefined;
  let type: EdgeRef | undefined;
  let endNodes: EdgeRef[] | undefined;
  for (const clause of and as Array<
    Record<string, { property?: string[]; value?: unknown; values?: unknown }>
  >) {
    const property = (clause.equals ?? clause.in)?.property?.join(".");
    if (clause.equals && property === "edge.type") type = clause.equals.value as EdgeRef;
    else if (clause.in && property === "edge.endNode") endNodes = clause.in.values as EdgeRef[];
  }
  return type && endNodes ? { type, endNodes } : undefined;
}

const sameRef = (a: EdgeRef | undefined, b: EdgeRef | undefined) =>
  a?.space === b?.space && a?.externalId === b?.externalId;

/**
 * Answers an edge existence check from the recording: the first recorded edge of the same type
 * whose end node is one of the requested ones, or none. Returns undefined when `args` is not such
 * a check.
 */
export function answerEdgeExistsFromRecording(
  calls: readonly RecordedCall[],
  args: unknown
): { items: unknown[] } | undefined {
  const check = edgeExistsCheck(args);
  if (!check) return undefined;
  for (const call of calls) {
    if (call.path !== "instances.list") continue;
    const items = (call.result as { items?: unknown[] } | undefined)?.items ?? [];
    const edge = (items as RecordedEdge[]).find(
      (item) =>
        sameRef(item?.type, check.type) && check.endNodes.some((end) => sameRef(item?.endNode, end))
    );
    if (edge) return { items: [structuredClone(edge)] };
  }
  return { items: [] };
}

/** JSON with object keys sorted, so equal arguments always produce equal keys. */
export function canonicalJson(value: unknown): string {
  return JSON.stringify(sortKeys(JSON.parse(JSON.stringify(value ?? null))));
}

function sortKeys(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sortKeys);
  if (value !== null && typeof value === "object") {
    const source = value as Record<string, unknown>;
    return Object.fromEntries(
      Object.keys(source)
        .sort()
        .map((key) => [key, sortKeys(source[key])])
    );
  }
  return value;
}

/** The user-node upserts the 1.1.0 load priming makes (BlueprintUser view only). */
export function isBlueprintUserUpsert(args: unknown): boolean {
  const items = (args as { items?: unknown } | undefined)?.items;
  if (!Array.isArray(items) || items.length === 0) return false;
  return items.every((item) => {
    const sources = (item as { sources?: Array<{ source?: { externalId?: string } }> }).sources;
    return (
      (item as { instanceType?: string }).instanceType === "node" &&
      Array.isArray(sources) &&
      sources.length > 0 &&
      sources.every((s) => s.source?.externalId === "BlueprintUser")
    );
  });
}

/** A retrieve whose only view is BlueprintUser (the user node ensure lookup). */
export function isBlueprintUserRead(args: unknown): boolean {
  const sources = (args as { sources?: Array<{ source?: { externalId?: string } }> } | undefined)
    ?.sources;
  return (
    Array.isArray(sources) &&
    sources.length > 0 &&
    sources.every((s) => s.source?.externalId === "BlueprintUser")
  );
}

function recordedError(error: NonNullable<RecordedCall["error"]>): Error {
  const err = new Error(error.message ?? "recorded error") as Error & { status?: number };
  if (error.name) err.name = error.name;
  if (error.status !== undefined) err.status = error.status;
  return err;
}

type Entry = { call: RecordedCall; cursor: number };

/**
 * @param calls the recording; `instancesApi.*` duplicates are ignored (the recorder logged every
 * call under both names).
 */
export function createReplayClient(calls: readonly RecordedCall[]): ReplayClient {
  const entries = new Map<string, Entry[]>();
  for (const call of calls) {
    if (call.path.startsWith("instancesApi.")) continue;
    const key = `${call.path}\n${canonicalJson(call.args)}`;
    const list = entries.get(key) ?? [];
    list.push({ call, cursor: 0 });
    entries.set(key, list);
  }
  const served = new Map<string, number>();

  const stats: ReplayStats = {
    matched: 0,
    repeated: 0,
    userLookups: 0,
    derived: 0,
    unmatched: [],
  };
  const writes: CapturedWrite[] = [];
  const userNodeUpserts: CapturedWrite[] = [];
  let writeMode: WriteMode = "reject";
  let unrecordedReads: UnrecordedReadMode = "throw";

  const read = (path: string, args: unknown[]): Promise<unknown> => {
    const key = `${path}\n${canonicalJson(args)}`;
    const list = entries.get(key);
    if (!list && path === "instances.retrieve" && isBlueprintUserRead(args[0])) {
      // The export's priming never got past its refused user-node upsert, so these lookups were
      // not recorded. The user node "does not exist" and the (answered) upsert creates it.
      stats.userLookups += 1;
      return Promise.resolve({ items: [] });
    }
    if (!list && path === "instances.list") {
      const answer = answerEdgeExistsFromRecording(calls, args[0]);
      if (answer) {
        stats.derived += 1;
        return Promise.resolve(answer);
      }
    }
    if (!list) {
      stats.unmatched.push({ path, args: JSON.parse(canonicalJson(args)) });
      if (unrecordedReads === "empty") {
        return Promise.resolve(path === "instances.query" ? { items: {} } : { items: [] });
      }
      return Promise.reject(
        new Error(
          `[compat replay] no recording for read ${path} (${key.length} bytes of arguments)`
        )
      );
    }
    const index = served.get(key) ?? 0;
    const call = list[Math.min(index, list.length - 1)].call;
    served.set(key, index + 1);
    stats.matched += 1;
    if (index >= list.length) stats.repeated += 1;
    if (call.error) return Promise.reject(recordedError(call.error));
    return Promise.resolve(structuredClone(call.result));
  };

  const write = (path: string, args: unknown[]): Promise<unknown> => {
    const captured = { path, args: structuredClone(args) };
    if (path === "instances.upsert" && isBlueprintUserUpsert(args[0])) {
      userNodeUpserts.push(captured);
      return Promise.resolve({ items: [] });
    }
    writes.push(captured);
    if (writeMode === "capture") return Promise.resolve({ items: [] });
    return Promise.reject(new Error(`[compat replay] write blocked: ${path}`));
  };

  const branch = (path: string[]): unknown =>
    new Proxy(() => undefined, {
      get: (_target, prop) => {
        if (typeof prop !== "string" || prop === "then") return undefined;
        return branch([...path, prop]);
      },
      apply: (_target, _this, args: unknown[]) => {
        const name = path.join(".");
        return WRITE_METHODS.has(path[path.length - 1]) ? write(name, args) : read(name, args);
      },
    });

  return {
    client: branch([]) as CogniteClient,
    stats,
    writes,
    userNodeUpserts,
    setWriteMode: (mode) => {
      writeMode = mode;
    },
    setUnrecordedReadMode: (mode) => {
      unrecordedReads = mode;
    },
  };
}
