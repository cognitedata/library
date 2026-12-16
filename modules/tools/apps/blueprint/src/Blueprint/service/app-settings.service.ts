import { getAppConfig } from "@/app-config";

/**
 * DMS view triplet from the Blueprint config node (`dataModel.views`).
 *
 * - `space` + `externalId` — required; identify which view to use per resource type.
 * - `version` — **optional**. When omitted, the app queries DMS at startup for the latest
 *   deployed version (`resolveLatestViewVersions`). When set, that version is pinned and
 *   DMS is not consulted for that view.
 */
export type ResourceViewConfig = {
  space: string;
  externalId: string;
  version?: string;
};

/** View triplet with `version` guaranteed — use for DMS API calls after config load. */
export type ResolvedResourceViewConfig = ResourceViewConfig & { version: string };

export function getResourceViewFromAppSettings(
  config: AppSettings,
  dataSourceKey: string
): ResourceViewConfig | undefined {
  const v = config[dataSourceKey as keyof AppSettings];
  if (v == null || typeof v !== "object" || Array.isArray(v)) return undefined;
  const rc = v as ResourceViewConfig;
  if (typeof rc.externalId !== "string") return undefined;
  return rc;
}

/** Ordered keys for DMS view triplets on AppSettings (excludes `fileInspectorFields` / `assetCardFields`). */
export const APP_SETTINGS_VIEW_KEYS = ["Asset", "Time Series", "File"] as const;
export type AppSettingsViewKey = (typeof APP_SETTINGS_VIEW_KEYS)[number];
/** Rule condition editor data sources — File is inspector-only, not a rule target. */
export const RULE_DATA_SOURCE_VIEW_KEYS = APP_SETTINGS_VIEW_KEYS.filter(
  (key) => key !== "File"
) as Exclude<AppSettingsViewKey, "File">[];

/** Keys are display labels (e.g. "Asset"); values are view triplets from the config node. */
export type AppSettings = {
  Asset?: ResourceViewConfig;
  "Time Series"?: ResourceViewConfig;
  File?: ResourceViewConfig;
  /** Property keys to show in the file inspector sidebar. */
  fileInspectorFields?: string[];
  /** Property keys from the configured Asset view shown on pinned asset cards. */
  assetCardFields?: string[];
} & Record<string, ResourceViewConfig | string[] | undefined>;

function nodeViewForKey(key: AppSettingsViewKey): ResourceViewConfig {
  const views = getAppConfig().dataModel.views;
  if (key === "Asset") return views.asset;
  if (key === "Time Series") return views.timeSeries;
  return views.file;
}

/** Builds an AppSettings view-triplet map from the installed config node. */
export function getAppSettingsFromNode(): AppSettings {
  const node = getAppConfig();
  return {
    Asset: { ...node.dataModel.views.asset },
    "Time Series": { ...node.dataModel.views.timeSeries },
    File: { ...node.dataModel.views.file },
    fileInspectorFields: [...node.fields.fileInspectorFields],
    assetCardFields: [...node.fields.assetCardFields],
  };
}

/** Resolved list of file inspector field keys. */
export function resolveFileInspectorFields(settings: AppSettings): string[] {
  const raw = settings.fileInspectorFields;
  if (Array.isArray(raw) && raw.length > 0) {
    return raw.map((x) => String(x).trim()).filter(Boolean);
  }
  return [...getAppConfig().fields.fileInspectorFields];
}

/** Resolved list of asset card field keys. */
export function resolveAssetCardFields(settings: AppSettings): string[] {
  const raw = settings.assetCardFields;
  if (Array.isArray(raw) && raw.length > 0) {
    return raw.map((x) => String(x).trim()).filter(Boolean);
  }
  return [...getAppConfig().fields.assetCardFields];
}

/** Resolved list of time series card field keys. */
export function resolveTimeSeriesCardFields(): string[] {
  return [...getAppConfig().fields.timeSeriesCardFields];
}

/** Application settings derived from the config node (agent ID, etc.). */
export type ApplicationSettings = {
  defaultAgentIds?: string[];
  agentExternalId?: string;
};

/** Access control configuration from the config node. IDs must be strings to match JWT group IDs. */
export type AccessControlSettings = {
  superuserGroupIds: string[];
  editorGroupIds: string[];
};

export type AppJsonLoadResult = {
  dataModelSettings: AppSettings;
  application: ApplicationSettings;
  accessControl: AccessControlSettings;
};

export const findViewByExternalId = (
  settings: AppSettings,
  externalId: string
): ResourceViewConfig | undefined => {
  for (const key of APP_SETTINGS_VIEW_KEYS) {
    const v = settings[key];
    if (v?.externalId === externalId) return v;
  }
  for (const key of APP_SETTINGS_VIEW_KEYS) {
    const v = nodeViewForKey(key);
    if (v.externalId === externalId) return v;
  }
  return undefined;
};

/** Shape expected by diagram annotation CDF helpers (`ornate/shapes/file-url/cdf.ts`). */
export type DiagramAnnotationTriplet = {
  assetView: ResolvedResourceViewConfig;
  timeSeriesView: ResolvedResourceViewConfig;
  fileView: ResolvedResourceViewConfig;
};

export function diagramAnnotationTriplet(settings: AppSettings): DiagramAnnotationTriplet {
  return {
    assetView: resolvedAppView(settings, "Asset"),
    timeSeriesView: resolvedAppView(settings, "Time Series"),
    fileView: resolvedAppView(settings, "File"),
  };
}

/** Ensure a view triplet has a version string for DMS API calls (runtime-resolved or pinned). */
export function withViewVersion(
  view: ResourceViewConfig,
  fallback: ResourceViewConfig
): ResolvedResourceViewConfig {
  const version = view.version ?? fallback.version;
  if (!version) {
    throw new Error(
      `View ${view.space}/${view.externalId} has no version; set version in blueprint_config or ensure DMS resolution ran`
    );
  }
  return { ...view, version };
}

/** Resolve a loaded app-settings view with version fallback from the config node. */
export function resolvedAppView(
  settings: AppSettings,
  key: AppSettingsViewKey
): ResolvedResourceViewConfig {
  const fallback = nodeViewForKey(key);
  return withViewVersion(settings[key] ?? fallback, fallback);
}
