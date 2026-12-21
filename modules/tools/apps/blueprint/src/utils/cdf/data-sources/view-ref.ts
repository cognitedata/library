import type { ViewReference } from "@/utils/cdf/index";

/** Stable identity of a view: `space:externalId/version`. */
export function viewKey(view: ViewReference): string {
  return `${view.space}:${view.externalId}/${view.version}`;
}

export function sameView(a: ViewReference | undefined, b: ViewReference | undefined): boolean {
  return !!a && !!b && viewKey(a) === viewKey(b);
}

function clean(value: unknown): string {
  if (value == null) return "";
  const text = String(value).trim();
  // DMS rows mapped with String() turn a missing value into "undefined".
  return text === "undefined" || text === "null" ? "" : text;
}

/** The parts of a rule binding that name its view. */
export type BindingViewParts = {
  space?: unknown;
  view?: unknown;
  version?: unknown;
};

/** The view a rule binding reads from, or undefined when the binding doesn't name a full view. */
export function bindingViewRef(binding: BindingViewParts): ViewReference | undefined {
  const space = clean(binding.space);
  const externalId = clean(binding.view);
  const version = clean(binding.version);
  if (!space || !externalId || !version || externalId === "RELATION") return undefined;
  return { space, externalId, version };
}

/** The view's externalId as rules name it, also for bindings without a full view reference. */
export function bindingViewName(binding: BindingViewParts): string {
  return bindingViewRef(binding)?.externalId ?? clean(binding.view);
}

/** Ordered, de-duplicated view list (first occurrence wins). */
export function uniqueViews(views: ReadonlyArray<ViewReference | undefined>): ViewReference[] {
  const seen = new Set<string>();
  const out: ViewReference[] = [];
  for (const view of views) {
    if (!view?.space || !view.externalId || !view.version) continue;
    const key = viewKey(view);
    if (seen.has(key)) continue;
    seen.add(key);
    out.push({ space: view.space, externalId: view.externalId, version: view.version });
  }
  return out;
}
