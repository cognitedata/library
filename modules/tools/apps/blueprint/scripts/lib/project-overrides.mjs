/**
 * Per-project settings in app.json (`projectOverrides.<project>`), merged over the
 * base values. Same rules as src/config/project-overrides.ts: objects merge key by
 * key, arrays and other values replace.
 */

/** @param {unknown} value */
function isPlainObject(value) {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/**
 * @param {unknown} base
 * @param {unknown} override
 * @returns {unknown}
 */
function mergeOverride(base, override) {
  if (!isPlainObject(base) || !isPlainObject(override)) {
    return override;
  }
  const merged = { ...base };
  for (const [key, value] of Object.entries(override)) {
    merged[key] = key in base ? mergeOverride(base[key], value) : value;
  }
  return merged;
}

/**
 * @template {{ projectOverrides?: unknown }} T
 * @param {T} appJson
 * @param {string | undefined} project
 * @returns {T}
 */
export function applyProjectOverrides(appJson, project) {
  const overrides = isPlainObject(appJson.projectOverrides) ? appJson.projectOverrides : undefined;
  const forProject = project ? overrides?.[project] : undefined;
  if (!isPlainObject(forProject)) {
    return appJson;
  }
  return /** @type {T} */ (mergeOverride(appJson, forProject));
}
