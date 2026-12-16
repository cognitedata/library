import {
  APP_SETTINGS_VIEW_KEYS,
  type AppSettings,
  type ResourceViewConfig,
} from "@/Blueprint/service/app-settings.service";
import { createLogger } from "@/utils/logger";
import type { CogniteClient } from "@cognite/sdk";

const log = createLogger("resolve-view-versions");

/** Strip optional leading "v" and split into numeric semver segments. */
function parseVersionSegments(version: string): number[] {
  const stripped = version.replace(/^v/i, "");
  return stripped.split(".").map((part) => {
    const n = Number.parseInt(part, 10);
    return Number.isFinite(n) ? n : 0;
  });
}

function compareViewVersions(a: string, b: string): number {
  const aSegs = parseVersionSegments(a);
  const bSegs = parseVersionSegments(b);
  const maxLen = Math.max(aSegs.length, bSegs.length);
  for (let i = 0; i < maxLen; i++) {
    const diff = (aSegs[i] ?? 0) - (bSegs[i] ?? 0);
    if (diff !== 0) return diff;
  }
  return 0;
}

/** Pick the highest view version string using numeric segment comparison (e.g. v10 > v9). */
export function pickLatestVersion(versions: string[]): string | undefined {
  if (versions.length === 0) return undefined;
  return versions.reduce((best, current) =>
    compareViewVersions(current, best) > 0 ? current : best
  );
}

async function listViewVersionsForExternalId(
  sdk: CogniteClient,
  viewConfig: ResourceViewConfig
): Promise<string[]> {
  const views = await sdk.views
    .list({ space: viewConfig.space, allVersions: true })
    .autoPagingToArray();

  return views
    .filter((view) => view.externalId === viewConfig.externalId)
    .map((view) => view.version)
    .filter((version): version is string => typeof version === "string" && version.length > 0);
}

async function resolveLatestVersionForView(
  sdk: CogniteClient,
  key: string,
  viewConfig: ResourceViewConfig
): Promise<ResourceViewConfig> {
  if (viewConfig.version) {
    return viewConfig;
  }

  try {
    const versions = await listViewVersionsForExternalId(sdk, viewConfig);
    const latest = pickLatestVersion(versions);
    if (latest) {
      return { ...viewConfig, version: latest };
    }
    return viewConfig;
  } catch (error) {
    log.warn(`[resolveLatestViewVersions] Failed for ${key}`, {
      space: viewConfig.space,
      externalId: viewConfig.externalId,
      error,
    });
    return viewConfig;
  }
}

/**
 * Resolve DMS view versions for `dataModelSettings` entries that omit `version` in app.json.
 * Pinned versions (explicit in app.json) are left unchanged. Never throws.
 */
export async function resolveLatestViewVersions(
  sdk: CogniteClient,
  settings: AppSettings
): Promise<AppSettings> {
  const entries = await Promise.all(
    APP_SETTINGS_VIEW_KEYS.map(async (key) => {
      const viewConfig = settings[key];
      if (!viewConfig?.space || !viewConfig.externalId) {
        return [key, viewConfig] as const;
      }
      const resolved = await resolveLatestVersionForView(sdk, key, viewConfig);
      return [key, resolved] as const;
    })
  );

  return {
    ...settings,
    ...Object.fromEntries(entries),
  };
}
