import type { OrnateShapeObject } from "@/ornate/ornate";
import { flattenOrnateExport } from "@/ornate/ornate";
import {
  isBrokenShapeSize,
  isSizeKey,
  repairedShapeSize,
  withRepairedShapeSize,
} from "@/ornate/shapes/size-repair";

/** How a failed save should be handled. */
export type SaveErrorKind = "transient" | "forbidden" | "other";

function errorStatus(error: unknown): number | undefined {
  if (!error || typeof error !== "object") return undefined;
  const e = error as { status?: unknown; statusCode?: unknown; response?: { status?: unknown } };
  const raw = e.status ?? e.statusCode ?? e.response?.status;
  return typeof raw === "number" ? raw : undefined;
}

/**
 * Network problems, timeouts, rate limits and server errors are worth retrying on their own;
 * a 403 means the user lost edit access, so retrying cannot help.
 */
export function classifySaveError(error: unknown): SaveErrorKind {
  const status = errorStatus(error);
  if (status === 403 || status === 401) return "forbidden";
  if (status === 408 || status === 429 || (status !== undefined && status >= 500)) {
    return "transient";
  }
  if (status === undefined) {
    const message = error instanceof Error ? error.message : String(error ?? "");
    if (/network|failed to fetch|timeout|timed out|offline|load failed|aborted/i.test(message)) {
      return "transient";
    }
  }
  return "other";
}

const RETRY_DELAYS_MS = [2_000, 5_000, 15_000];
export const RETRY_STEADY_DELAY_MS = 30_000;

/** Backoff for the n-th automatic retry (0-based): 2 s, 5 s, 15 s, then every 30 s. */
export function saveRetryDelayMs(attempt: number): number {
  return RETRY_DELAYS_MS[attempt] ?? RETRY_STEADY_DELAY_MS;
}

/** Failures in a row after which the user is told the changes are not saved yet. */
export const SAVE_FAILURES_BEFORE_NOTICE = 3;

/** Refusals by the incomplete-export guard in a row, with nothing loading, before it is a failure. */
export const SAVE_REFUSALS_BEFORE_FAILURE = 5;

export const SAVE_REFUSED_MESSAGE =
  "Some of this blueprint didn't load, so it wasn't saved. Reload to try again.";

/** Plain-words message for a failed save, shown in the top bar and the leave dialog. */
export function describeSaveError(error: unknown): string {
  const kind = classifySaveError(error);
  if (kind === "forbidden") return "You no longer have edit access to this blueprint";
  if (kind === "transient") return "Connection problem";
  const message = error instanceof Error ? error.message : "";
  return message ? `Save failed: ${message}` : "Save failed";
}

function cleanValue(value: unknown, fixes: { count: number }): unknown {
  if (typeof value === "number") {
    if (Number.isFinite(value)) return value;
    fixes.count++;
    return 0;
  }
  if (typeof value === "function") {
    fixes.count++;
    return undefined;
  }
  if (Array.isArray(value)) {
    let changed = false;
    const out: unknown[] = [];
    for (const item of value) {
      if (typeof item === "function") {
        fixes.count++;
        changed = true;
        continue;
      }
      const next = cleanValue(item, fixes);
      if (next !== item) changed = true;
      out.push(next);
    }
    return changed ? out : value;
  }
  if (value && typeof value === "object" && Object.getPrototypeOf(value) === Object.prototype) {
    let changed = false;
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(value)) {
      if (v === undefined || typeof v === "function") {
        if (typeof v === "function") fixes.count++;
        changed = true;
        continue;
      }
      const next = cleanValue(v, fixes);
      if (next !== v) changed = true;
      out[k] = next;
    }
    return changed ? out : value;
  }
  return value;
}

/**
 * Lossless clean-up of an export before it is saved: functions and `undefined` go (they are never
 * meant to be persisted), NaN/Infinity become 0, and a width/height that would leave a shape
 * invisible is repaired (`withRepairedShapeSize`). Ids and content are never changed, and shapes
 * that need no fix keep their identity.
 */
export function sanitizeShapesForSave(shapes: OrnateShapeObject[]): {
  shapes: OrnateShapeObject[];
  fixes: number;
} {
  const fixes = { count: 0 };
  const out = shapes.map((shape) => {
    const cleaned = cleanValue(shape.attrs, fixes) as OrnateShapeObject["attrs"];
    const attrs = withRepairedShapeSize(cleaned);
    if (attrs !== cleaned) fixes.count++;
    const children = shape.children?.length
      ? sanitizeShapesForSave(shape.children as OrnateShapeObject[])
      : undefined;
    if (children) fixes.count += children.fixes;
    if (attrs === shape.attrs && (!children || children.shapes === shape.children)) return shape;
    return {
      ...shape,
      attrs,
      ...(children ? { children: children.shapes } : {}),
    } as OrnateShapeObject;
  });
  const unchanged = out.every((s, i) => s === shapes[i]);
  return { shapes: unchanged ? shapes : out, fixes: fixes.count };
}

/**
 * JSON replacer giving values as `sanitizeShapesForSave` stores them, so a live export and its
 * saved copy compare equal. Sizes are repaired only in a shape's own `attrs`, like the save does.
 */
function signatureReplacer(): (this: unknown, key: string, value: unknown) => unknown {
  const shapeAttrs = new WeakSet<object>();
  return function (this: unknown, key: string, value: unknown) {
    if (key === "attrs" && typeof value === "object" && value !== null) shapeAttrs.add(value);
    if (
      isSizeKey(key) &&
      typeof this === "object" &&
      this !== null &&
      shapeAttrs.has(this) &&
      "type" in this &&
      isBrokenShapeSize(this.type, value)
    ) {
      return repairedShapeSize(this.type);
    }
    if (typeof value === "number" && !Number.isFinite(value)) return 0;
    if (Array.isArray(value)) return value.filter((item) => typeof item !== "function");
    return value;
  };
}

/**
 * A comparison key for a shape list: equal for a live export and the saved (sanitized) copy of
 * it. Never throws: data JSON can't hold (BigInt, cycles) gets a stable stand-in, so one
 * unreadable shape can't break canvas loading.
 */
export function shapesSignature(shapes: unknown): string {
  try {
    return JSON.stringify(shapes, signatureReplacer()) ?? "";
  } catch {
    const seen = new WeakSet<object>();
    const toSignature = signatureReplacer();
    return (
      JSON.stringify(shapes, function (this: unknown, key: string, value: unknown) {
        if (typeof value === "bigint") return `${value}n`;
        if (value && typeof value === "object") {
          if (seen.has(value)) return "[Circular]";
          seen.add(value);
        }
        return toSignature.call(this, key, value);
      }) ?? ""
    );
  }
}

export type UnsavedShape = {
  id: string;
  /** Konva class or shape type, for the list in the top bar. */
  type: string;
  name?: string;
  reason: string;
};

function describeShape(shape: OrnateShapeObject): Pick<UnsavedShape, "type" | "name"> {
  const a = shape.attrs as Record<string, unknown>;
  const type = String(a.type ?? shape.className ?? "Shape");
  const name =
    (typeof a.fileName === "string" && a.fileName) ||
    (typeof a.coreTimeseriesName === "string" && a.coreTimeseriesName) ||
    (typeof a.coreAssetName === "string" && a.coreAssetName) ||
    (typeof a.text === "string" && a.text.slice(0, 40)) ||
    undefined;
  return { type, name };
}

/**
 * Splits off top-level shapes whose data can't be serialized; everything else saves. Returns
 * the same array when every shape is fine.
 */
export function partitionSaveableShapes(shapes: OrnateShapeObject[]): {
  shapes: OrnateShapeObject[];
  unsaved: UnsavedShape[];
} {
  const unsaved: UnsavedShape[] = [];
  const keep: OrnateShapeObject[] = [];
  for (const shape of shapes) {
    try {
      JSON.stringify(shape);
      keep.push(shape);
    } catch {
      unsaved.push({
        id: String(shape.attrs?.id ?? ""),
        ...describeShape(shape),
        reason: "Shape data couldn't be read",
      });
    }
  }
  return { shapes: unsaved.length ? keep : shapes, unsaved };
}

/** Ids (flat, including nested shapes) that were saved last time but are no longer exported. */
export function countShapesRemovedSince(
  previous: OrnateShapeObject[] | undefined,
  current: OrnateShapeObject[] | undefined
): number {
  if (!previous?.length) return 0;
  const now = new Set<string>();
  for (const s of flattenOrnateExport(current ?? [])) {
    const id = s.attrs?.id;
    if (id !== undefined && id !== null) now.add(String(id));
  }
  let removed = 0;
  for (const s of flattenOrnateExport(previous)) {
    const id = s.attrs?.id;
    if (id !== undefined && id !== null && !now.has(String(id))) removed++;
  }
  return removed;
}
