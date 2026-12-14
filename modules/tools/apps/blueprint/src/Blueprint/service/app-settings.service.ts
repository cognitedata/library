import { createLogger } from "@/utils/logger";
import type { IAppSettingsService } from "./IAppSettingsService";

import { applyProjectOverrides } from "@/config/project-overrides";
import bundledAppJson from "../../../app.json";

const log = createLogger("AppSettingsService");

/**
 * DMS view triplet from `app.json` → `dataModelSettings`.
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

/** Keys are display labels (e.g. "Asset"); values are view triplets from app.json `dataModelSettings`. */
export type AppSettings = {
  Asset?: ResourceViewConfig;
  "Time Series"?: ResourceViewConfig;
  File?: ResourceViewConfig;
  /** Property keys to show in the file inspector sidebar (global, persisted in DMS AppSettings). */
  fileInspectorFields?: string[];
  /** Property keys from the configured Asset view shown on pinned asset cards (global, DMS). */
  assetCardFields?: string[];
} & Record<string, ResourceViewConfig | string[] | undefined>;

/** Default CogniteFile / custom file view properties shown in the file inspector when none configured in DMS. */
export const DEFAULT_FILE_INSPECTOR_FIELDS: readonly string[] = [
  "name",
  "description",
  "source",
  "uploadedTime",
];

/** Default asset metadata rows on asset cards (matches previous hardcoded card). */
export const DEFAULT_ASSET_CARD_FIELDS: readonly string[] = [
  "description",
  "type",
  "assetClass",
  "tags",
  "parent",
];

/** Default time series metadata rows when no browser override is stored. */
export const DEFAULT_TIMESERIES_CARD_FIELDS: readonly string[] = ["description", "unit", "type"];

export const APP_SETTINGS_DEFAULTS: AppSettings = {
  Asset: { space: "cdf_cdm", externalId: "CogniteAsset", version: "v1" },
  "Time Series": { space: "cdf_cdm", externalId: "CogniteTimeSeries", version: "v1" },
  File: { space: "cdf_cdm", externalId: "CogniteFile", version: "v1" },
  fileInspectorFields: [...DEFAULT_FILE_INSPECTOR_FIELDS],
  assetCardFields: [...DEFAULT_ASSET_CARD_FIELDS],
};

/** Resolved list of file inspector field keys (never empty). */
export function resolveFileInspectorFields(settings: AppSettings): string[] {
  const raw = settings.fileInspectorFields;
  if (Array.isArray(raw) && raw.length > 0) {
    return raw.map((x) => String(x).trim()).filter(Boolean);
  }
  return [...DEFAULT_FILE_INSPECTOR_FIELDS];
}

/** Resolved list of asset card field keys (never empty). */
export function resolveAssetCardFields(settings: AppSettings): string[] {
  const raw = settings.assetCardFields;
  if (Array.isArray(raw) && raw.length > 0) {
    return raw.map((x) => String(x).trim()).filter(Boolean);
  }
  return [...DEFAULT_ASSET_CARD_FIELDS];
}

/** Optional `application` block from app.json (agent IDs, etc.). */
export type ApplicationSettings = {
  defaultAgentIds?: string[];
  agentExternalId?: string;
};

/** Access control configuration from app.json. IDs must be strings to match JWT group IDs. */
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
    const v = APP_SETTINGS_DEFAULTS[key];
    if (v?.externalId === externalId) return v;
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
    assetView: withViewVersion(
      settings.Asset ?? APP_SETTINGS_DEFAULTS.Asset!,
      APP_SETTINGS_DEFAULTS.Asset!
    ),
    timeSeriesView: withViewVersion(
      settings["Time Series"] ?? APP_SETTINGS_DEFAULTS["Time Series"]!,
      APP_SETTINGS_DEFAULTS["Time Series"]!
    ),
    fileView: withViewVersion(
      settings.File ?? APP_SETTINGS_DEFAULTS.File!,
      APP_SETTINGS_DEFAULTS.File!
    ),
  };
}

/** Ensure a view triplet has a version string for DMS API calls (runtime-resolved or default). */
export function withViewVersion(
  view: ResourceViewConfig,
  fallback: ResourceViewConfig
): ResolvedResourceViewConfig {
  const version = view.version ?? fallback.version;
  if (!version) {
    throw new Error(
      `View ${view.space}/${view.externalId} has no version; set version in app.json or ensure DMS resolution ran`
    );
  }
  return { ...view, version };
}

/** Resolve a loaded app-settings view with version fallback from CDM defaults. */
export function resolvedAppView(
  settings: AppSettings,
  key: AppSettingsViewKey
): ResolvedResourceViewConfig {
  const fallback = APP_SETTINGS_DEFAULTS[key]!;
  return withViewVersion(settings[key] ?? fallback, fallback);
}

/**
 * Merge `app.json` `dataModelSettings` with defaults.
 * Per-view entries from app.json replace defaults; omitted `version` is not inherited from CDM defaults
 * so startup can resolve the latest deployed version from DMS.
 */
export function mergeAppJsonDataModelSettings(fromJson: AppSettings | undefined): AppSettings {
  if (!fromJson) {
    return { ...APP_SETTINGS_DEFAULTS };
  }

  const merged: AppSettings = {
    fileInspectorFields: resolveFileInspectorFields(fromJson),
    assetCardFields: resolveAssetCardFields(fromJson),
  };

  for (const key of APP_SETTINGS_VIEW_KEYS) {
    const fromApp = fromJson[key];
    if (fromApp?.space && fromApp.externalId) {
      merged[key] = {
        space: fromApp.space,
        externalId: fromApp.externalId,
        ...(fromApp.version ? { version: fromApp.version } : {}),
      };
    } else {
      merged[key] = APP_SETTINGS_DEFAULTS[key];
    }
  }

  return merged;
}

/**
 * Merge DMS-stored AppSettings with bundled deployment config.
 * View triplets (Asset / Time Series / File) always come from the bundled app.json so a stale
 * DMS AppSettings node cannot override deployment targets. DMS may still supply field prefs.
 */
export function mergeBundledAndDmsDataModelSettings(
  fromBundled: AppSettings,
  fromDms: AppSettings | null | undefined
): AppSettings {
  if (!fromDms) {
    return fromBundled;
  }

  const merged: AppSettings = {
    ...fromBundled,
    fileInspectorFields: resolveFileInspectorFields(fromBundled),
    assetCardFields: resolveAssetCardFields(fromBundled),
  };

  for (const key of APP_SETTINGS_VIEW_KEYS) {
    merged[key] = fromBundled[key] ?? APP_SETTINGS_DEFAULTS[key];
  }

  if (fromDms.fileInspectorFields?.length) {
    merged.fileInspectorFields = resolveFileInspectorFields({
      fileInspectorFields: fromDms.fileInspectorFields,
    });
  }
  if (fromDms.assetCardFields?.length) {
    merged.assetCardFields = resolveAssetCardFields({
      assetCardFields: fromDms.assetCardFields,
    });
  }

  return merged;
}

type BundledAppJson = {
  projectOverrides?: unknown;
  dataModelSettings?: AppSettings;
  application?: ApplicationSettings;
  accessControl?: AccessControlSettings;
};

/**
 * Reads `dataModelSettings`, `application`, and `accessControl` from the **bundled** root `app.json`,
 * with `projectOverrides.<project>` applied for the project the app runs in.
 * Reads directly from the Vite-bundled import on every call — no static cache — so HMR and
 * hard-refreshes always reflect the current app.json without stale values.
 */
export async function loadBundledAppJson(project?: string): Promise<AppJsonLoadResult> {
  try {
    const configData = applyProjectOverrides(bundledAppJson as BundledAppJson, project);
    const mergedDm = mergeAppJsonDataModelSettings(configData.dataModelSettings);
    const dataModelSettings: AppSettings = {
      ...mergedDm,
      fileInspectorFields: resolveFileInspectorFields(mergedDm),
      assetCardFields: resolveAssetCardFields(mergedDm),
    };
    if (!configData.dataModelSettings) {
      log.warn("No dataModelSettings in bundled app.json, using defaults");
    }
    return {
      dataModelSettings,
      application: configData.application ?? {},
      accessControl: configData.accessControl ?? { superuserGroupIds: [], editorGroupIds: [] },
    };
  } catch (error) {
    log.warn("Could not read bundled app.json, using defaults:", error);
    return {
      dataModelSettings: APP_SETTINGS_DEFAULTS,
      application: {},
      accessControl: { superuserGroupIds: [], editorGroupIds: [] },
    };
  }
}

/** Named export for call sites that prefer `AppSettingsService.load()`. */
export const AppSettingsService = {
  load: loadBundledAppJson,
} satisfies IAppSettingsService;
