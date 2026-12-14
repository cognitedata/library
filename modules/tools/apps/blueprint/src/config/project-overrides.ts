/**
 * Per-project settings in app.json.
 *
 * One build serves every project in `deployments[]`. Settings that differ between
 * projects (view versions, the agent's data model version) live under
 * `projectOverrides.<project>` and are merged over the base values at runtime.
 * scripts/lib/project-overrides.mjs does the same for the deploy scripts.
 */

type PlainObject = Record<string, unknown>;

function isPlainObject(value: unknown): value is PlainObject {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** Deep merge: objects merge key by key; arrays and other values replace. */
function mergeOverride(base: unknown, override: unknown): unknown {
  if (!isPlainObject(base) || !isPlainObject(override)) {
    return override;
  }
  const merged: PlainObject = { ...base };
  for (const [key, value] of Object.entries(override)) {
    merged[key] = key in base ? mergeOverride(base[key], value) : value;
  }
  return merged;
}

export function applyProjectOverrides<T extends { projectOverrides?: unknown }>(
  appJson: T,
  project: string | undefined
): T {
  const overrides = isPlainObject(appJson.projectOverrides) ? appJson.projectOverrides : undefined;
  const forProject = project ? overrides?.[project] : undefined;
  if (!isPlainObject(forProject)) {
    return appJson;
  }
  return mergeOverride(appJson, forProject) as T;
}
