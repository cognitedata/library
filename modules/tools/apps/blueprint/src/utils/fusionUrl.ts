/**
 * Cognite Fusion URL Utilities
 * Functions for generating URLs to Cognite Fusion for various resource types.
 *
 * URL Format Examples:
 * - File (classic): https://{org}.fusion.cognite.com/{project}/search/file/123?cluster=…
 * - Asset (DMS): https://{org}.fusion.cognite.com/{project}/search/asset/{space}/{version}/{view}/{instanceSpace}/{externalId}?cluster=…
 * - Timeseries (DMS): https://{org}.fusion.cognite.com/{project}/search/timeseries/{space}/{version}/{view}/{instanceSpace}/{externalId}?cluster=…
 * - File (DMS): https://{org}.fusion.cognite.com/{project}/data-management/explorer/…
 */

import { getAppConfig as getBlueprintConfig } from "@/app-config";
import { currentAppIdentity } from "@/config/app-identity";
import { type AppDeployment, currentDeployment, getRuntimeProject } from "@/config/deployment";
import {
  FUSION_INTERNAL_STATE_PARAM,
  type FusionShareUrlConfig,
  parseFusionHostFromUrl,
  serializeFusionNavigationState,
} from "@/contexts/fusionHostNavigation";
import {
  getCogniteAssetView,
  getCogniteFileView,
  getCogniteTimeSeriesView,
} from "@/utils/cdf/cdm-views";
import appConfig from "../../app.json";

// ============================================================================
// Types
// ============================================================================

interface FusionUrlOptions {
  /** Fusion subdomain, the organization (e.g., "acme") */
  subdomain?: string;
  /** CDF cluster URL (e.g., "az-eastus-1.cognitedata.com") */
  cluster?: string;
  /** CDF project name */
  project?: string;
  /** Workspace name (optional) */
  workspace?: string;
}

interface FileUrlOptions extends FusionUrlOptions {
  /** Search query to highlight (e.g., file name) */
  searchQuery?: string;
  /** Whether to auto-open the preview panel */
  openPreview?: boolean;
}

// ============================================================================
// Constants
// ============================================================================

/** Default Cognite Fusion base domain from the config node. */
function getFusionDomain(): string {
  return getBlueprintConfig().fusion.hostSuffix.replace(/^\./, "");
}

/**
 * Extract cluster hostname from baseUrl (e.g., "https://az-eastus-1.cognitedata.com" -> "az-eastus-1.cognitedata.com")
 */
function extractClusterFromBaseUrl(baseUrl: string): string {
  try {
    const url = new URL(baseUrl);
    return url.hostname;
  } catch {
    // If parsing fails, try to extract manually
    return baseUrl.replace(/^https?:\/\//, "").replace(/\/$/, "");
  }
}

/**
 * Determine cluster from the deployment the app runs in: explicit cluster, else from baseUrl.
 * Empty when neither is set.
 */
function getClusterFromDeployment(deployment: AppDeployment): string {
  if (deployment.cluster) {
    // If cluster is just the subdomain (e.g., "az-eastus-1"), append .cognitedata.com
    return deployment.cluster.includes(".")
      ? deployment.cluster
      : `${deployment.cluster}.cognitedata.com`;
  }

  if (deployment.baseUrl) {
    return extractClusterFromBaseUrl(deployment.baseUrl);
  }

  return "";
}

const fusionConfig = (appConfig as { fusion?: { searchWorkspace?: string } }).fusion;
const SEARCH_WORKSPACE = fusionConfig?.searchWorkspace?.trim() || undefined;

/** The Fusion page embedding the app (its org, and project and cluster when the full URL is sent). */
function fusionHostFromReferrer() {
  if (typeof document === "undefined" || !document.referrer) return null;
  return parseFusionHostFromUrl(document.referrer);
}

/**
 * Configuration for links: the app.json deployment matching the project the app runs in, else
 * what the embedding Fusion page tells. An unknown org gives a plain fusion.cognite.com link
 * (Fusion asks for the organization), and an unknown cluster is left out of the link.
 */
function getAppConfig() {
  const deployment = currentDeployment();
  const host = deployment ? null : fusionHostFromReferrer();
  return {
    org: deployment?.org || host?.subdomain || "",
    project: deployment?.project || getRuntimeProject() || host?.project || "",
    cluster: deployment ? getClusterFromDeployment(deployment) : host?.cluster || "",
    searchWorkspace: SEARCH_WORKSPACE,
  };
}

/** Fusion host for an org, or the org-less Fusion host when the org is unknown. */
function fusionHost(subdomain: string | undefined): string {
  return subdomain ? `${subdomain}.${getFusionDomain()}` : getFusionDomain();
}

// ============================================================================
// Helper Functions
// ============================================================================

/**
 * Attempts to extract configuration from the current URL or app.json
 */
function getDefaultConfig(): {
  subdomain: string;
  cluster: string;
  project: string;
  workspace?: string;
} {
  // Try to extract from current URL if running in Fusion
  if (typeof window !== "undefined") {
    const hostname = window.location.hostname;
    const searchParams = new URLSearchParams(window.location.search);

    // Check if we're in a Fusion environment
    if (hostname.includes("fusion.cognite.com")) {
      // URL pattern: {subdomain}.fusion.cognite.com/{project}/...
      const subdomainMatch = hostname.match(/^([^.]+)\.fusion\.cognite\.com/);
      const pathMatch = window.location.pathname.match(/^\/([^/]+)/);
      const cluster = searchParams.get("cluster") || getAppConfig().cluster;
      const workspace = SEARCH_WORKSPACE ?? searchParams.get("workspace") ?? undefined;

      if (subdomainMatch && pathMatch) {
        return {
          subdomain: subdomainMatch[1],
          project: pathMatch[1],
          cluster: cluster,
          workspace: workspace,
        };
      }
    }
  }

  // Use app.json configuration as default
  const config = getAppConfig();
  return {
    subdomain: config.org,
    cluster: config.cluster,
    project: config.project,
    workspace: config.searchWorkspace,
  };
}

/**
 * Builds the base Fusion URL with optional query parameters
 */
function buildFusionUrl(path: string, options: FusionUrlOptions = {}): string {
  const config = getDefaultConfig();
  const subdomain = options.subdomain || config.subdomain;
  const project = options.project || config.project;
  const cluster = options.cluster || config.cluster;
  const workspace = options.workspace || config.workspace;

  const baseUrl = `https://${fusionHost(subdomain)}/${project}${path}`;

  // Build query parameters
  const params = new URLSearchParams();
  if (cluster) params.set("cluster", cluster);
  if (workspace) params.set("workspace", workspace);

  const queryString = params.toString();
  return queryString ? `${baseUrl}?${queryString}` : baseUrl;
}

// ============================================================================
// URL Generators
// ============================================================================

/**
 * Generates a shareable Fusion URL for a Blueprint custom app instance.
 *
 * Always returns a `fusion.cognite.com` URL — never localhost.
 * In local dev the path uses `/custom-apps/development/{appExternalId}/{port}`.
 * In production it uses `/custom-apps/app/{appExternalId}`.
 *
 * @example
 * // Dev (app served from localhost:3001):
 * // https://acme.fusion.cognite.com/acme-dev/custom-apps/development/blueprint/3001?cluster=…&workspace=…&blueprintId=…
 */
export function generateBlueprintShareUrl(
  blueprintId: string,
  config: FusionShareUrlConfig,
  options?: { appExternalId?: string; isDevelopmentHost?: boolean; developmentPort?: string }
): string {
  const subdomain = config.subdomain;
  const project = config.project;
  const cluster = config.cluster;
  const workspace = config.workspace;
  // The app's id in the link's project: links to another project open the app it has there.
  const appExternalId =
    options?.appExternalId ?? currentAppIdentity(project || undefined).externalId;

  const isDev =
    options?.isDevelopmentHost ??
    (typeof window !== "undefined" &&
      (window.location.hostname === "localhost" || window.location.hostname === "127.0.0.1"));
  const port =
    options?.developmentPort ??
    (typeof window !== "undefined" && window.location.port ? window.location.port : "3001");
  const path = isDev
    ? `/custom-apps/development/${appExternalId}/${port}`
    : `/custom-apps/app/${appExternalId}`;

  const baseUrl = `https://${subdomain}.${getFusionDomain()}/${project}${path}`;

  const params = new URLSearchParams();
  if (cluster) params.set("cluster", cluster);
  if (workspace) params.set("workspace", workspace);
  if (blueprintId) {
    params.set(
      FUSION_INTERNAL_STATE_PARAM,
      serializeFusionNavigationState("blueprint", blueprintId)
    );
  }

  const queryString = params.toString();
  return queryString ? `${baseUrl}?${queryString}` : baseUrl;
}

/**
 * Generates a Cognite Fusion URL for a file by its numeric ID
 *
 * URL Format: https://{subdomain}.fusion.cognite.com/{project}/search/file/{fileId}?cluster={cluster}&workspace={workspace}#searchQuery=...&preview_instance=...
 *
 * @param fileId - The numeric ID of the file
 * @param options - Optional URL configuration including search query and preview options
 * @returns Full Fusion URL to the file
 *
 * @example
 * ```typescript
 * const url = generateFileFusionUrl(6633667263104505, {
 *   searchQuery: "ME-P-0153-001.pdf",
 *   openPreview: true
 * });
 * // Returns: https://acme.fusion.cognite.com/acme-prod/search/file/6633667263104505?cluster=...#searchQuery="ME-P-0153-001.pdf"&searchCategory="file"&preview_instance={"id":6633667263104505,"type":"file"}
 * ```
 */
export function generateFileFusionUrl(
  fileId: number | string,
  options: FileUrlOptions = {}
): string {
  // Ensure fileId is used as a number in the URL path and JSON
  const numericFileId = typeof fileId === "string" ? Number.parseInt(fileId, 10) : fileId;
  const baseUrl = buildFusionUrl(`/search/file/${numericFileId}`, options);

  // Build hash fragment for search and preview
  const hashParts: string[] = [];

  // Add searchCategory first (matching expected URL format)
  if (options.searchQuery) {
    hashParts.push(`searchCategory=${encodeURIComponent('"file"')}`);
    // Encode the search query with quotes
    hashParts.push(`searchQuery=${encodeURIComponent(`"${options.searchQuery}"`)}`);
  }

  if (options.openPreview !== false) {
    // Default to opening preview - id must be numeric for Fusion to recognize it
    const previewInstance = JSON.stringify({
      id: numericFileId,
      type: "file",
    });
    hashParts.push(`preview_instance=${encodeURIComponent(previewInstance)}`);
  }

  if (hashParts.length > 0) {
    return `${baseUrl}#${hashParts.join("&")}`;
  }

  return baseUrl;
}

/**
 * Generates a Cognite Fusion URL for a DMS file instance
 *
 * This function uses the DMS explorer URL format for file instances.
 * When a numeric fileId is provided, it can also generate the search/file URL
 * with preview support.
 *
 * @param externalId - The external ID of the file instance
 * @param instanceSpace - The space where the instance is stored (used for reference)
 * @param viewSpace - The space containing the view definition (optional, for DMS explorer fallback)
 * @param viewVersion - The version of the view (optional)
 * @param viewExternalId - The external ID of the view (optional)
 * @param options - Optional URL configuration
 * @returns Full Fusion URL to the file
 *
 * @example
 * ```typescript
 * const url = generateDmsFileFusionUrl(
 *   "my-file-001",
 *   "ORG-COR-ALL-DAT"
 * );
 * ```
 */
export function generateDmsFileFusionUrl(
  externalId: string,
  instanceSpace: string,
  viewSpace = "ORG-COR-ALL-DMD",
  viewVersion = "v4",
  viewExternalId = "File_ext",
  options: FusionUrlOptions = {}
): string {
  // URL encode the components
  const encodedInstanceSpace = encodeURIComponent(instanceSpace);
  const encodedExternalId = encodeURIComponent(externalId);
  const encodedViewSpace = encodeURIComponent(viewSpace);
  const encodedViewVersion = encodeURIComponent(viewVersion);
  const encodedViewExternalId = encodeURIComponent(viewExternalId);

  // Build DMS explorer URL path
  const path = `/data-management/explorer/${encodedViewSpace}/${encodedViewExternalId}/${encodedViewVersion}/${encodedInstanceSpace}/${encodedExternalId}`;

  return buildFusionUrl(path, options);
}

/**
 * Fusion **DMS search** deep link to a file instance, following the unified search pattern.
 *
 * URL shape (Fusion unified search for DMS file resources):
 * `https://{subdomain}.fusion.cognite.com/{project}/search/file/{viewSpace}/{viewVersion}/{viewExternalId}/{instanceSpace}/{instanceExternalId}?cluster=…&workspace=…`
 *
 * @example
 * ```
 * generateDmsFileSearchUrl(
 *   "site_a:file:5914965671723912",
 *   "sp_site_a",
 *   "sp_dm",
 *   "v1",
 *   "CogniteFile"
 * )
 * // → https://acme.fusion.cognite.com/acme-prod/search/file/sp_dm/v1/CogniteFile/sp_site_a/site_a%3Afile%3A5914965671723912?cluster=…
 * ```
 */
export function generateDmsFileSearchUrl(
  externalId: string,
  instanceSpace: string,
  viewSpace = getCogniteFileView().space,
  viewVersion = getCogniteFileView().version,
  viewExternalId = getCogniteFileView().externalId,
  options: FusionUrlOptions = {}
): string {
  const encodedInstanceSpace = encodeURIComponent(instanceSpace);
  const encodedExternalId = encodeURIComponent(externalId);
  const encodedViewSpace = encodeURIComponent(viewSpace);
  const encodedViewVersion = encodeURIComponent(viewVersion);
  const encodedViewExternalId = encodeURIComponent(viewExternalId);
  const path = `/search/file/${encodedViewSpace}/${encodedViewVersion}/${encodedViewExternalId}/${encodedInstanceSpace}/${encodedExternalId}`;
  return buildFusionUrl(path, options);
}

/**
 * Fusion **DMS search** deep link to an asset instance, mirroring the unified search pattern.
 *
 * URL shape (Fusion unified search for DMS resources):
 * `https://{subdomain}.fusion.cognite.com/{project}/search/asset/{viewSpace}/{viewVersion}/{viewExternalId}/{instanceSpace}/{instanceExternalId}?cluster=…&workspace=…`
 *
 * @example
 * ```
 * generateDmsAssetFusionUrl(
 *   "site_a:asset:1620746598059541",
 *   "sp_site_a",
 *   "sp_site_a",
 *   "v1",
 *   "SiteAsset"
 * )
 * // → https://acme.fusion.cognite.com/acme-prod/search/asset/sp_site_a/v1/SiteAsset/sp_site_a/site_a%3Aasset%3A1620746598059541?cluster=…
 * ```
 */
export function generateDmsAssetFusionUrl(
  externalId: string,
  instanceSpace: string,
  viewSpace = getCogniteAssetView().space,
  viewVersion = getCogniteAssetView().version,
  viewExternalId = getCogniteAssetView().externalId,
  options: FusionUrlOptions = {}
): string {
  const encodedInstanceSpace = encodeURIComponent(instanceSpace);
  const encodedExternalId = encodeURIComponent(externalId);
  const encodedViewSpace = encodeURIComponent(viewSpace);
  const encodedViewVersion = encodeURIComponent(viewVersion);
  const encodedViewExternalId = encodeURIComponent(viewExternalId);

  const path = `/search/asset/${encodedViewSpace}/${encodedViewVersion}/${encodedViewExternalId}/${encodedInstanceSpace}/${encodedExternalId}`;

  return buildFusionUrl(path, options);
}

/**
 * Generates a Cognite Fusion file URL with full preview support
 *
 * This is the preferred function when you have a numeric file ID.
 * It generates a URL that:
 * - Opens directly to the file in the search view
 * - Optionally highlights the search query
 * - Automatically opens the preview panel
 *
 * @param fileId - The numeric ID of the file
 * @param fileName - The file name (used for search query highlighting)
 * @param options - Optional URL configuration
 * @returns Full Fusion URL with preview support
 *
 * @example
 * ```typescript
 * const url = generateFilePreviewUrl(6633667263104505, "ME-P-0153-001.pdf");
 * // Opens file with preview panel visible
 * ```
 */
export function generateFilePreviewUrl(
  fileId: number | string,
  fileName?: string,
  options: FusionUrlOptions = {}
): string {
  return generateFileFusionUrl(fileId, {
    ...options,
    searchQuery: fileName,
    openPreview: true,
  });
}

/**
 * Generates a Cognite Fusion URL for a time series (classic search, numeric ID)
 *
 * @param timeseriesId - The numeric ID of the time series
 * @param options - Optional URL configuration
 * @returns Full Fusion URL to the time series
 */
export function generateTimeseriesFusionUrl(
  timeseriesId: number | string,
  options: FusionUrlOptions = {}
): string {
  const encodedId = encodeURIComponent(timeseriesId.toString());
  return buildFusionUrl(`/search/timeSeries/${encodedId}`, options);
}

/**
 * Fusion **DMS search** deep link to a timeseries instance (unified search pattern).
 *
 * URL shape: `/search/timeseries/{viewSpace}/{viewVersion}/{viewExternalId}/{instanceSpace}/{instanceExternalId}`
 *
 * @example
 * ```
 * generateDmsTimeseriesFusionUrl(
 *   "site_a:ts:4553144264616242",
 *   "sp_site_a",
 *   "sp_site_a",
 *   "v1",
 *   "SiteTimeSeries"
 * )
 * // → https://acme.fusion.cognite.com/acme-prod/search/timeseries/sp_site_a/v1/SiteTimeSeries/sp_site_a/site_a%3Ats%3A4553144264616242?cluster=…
 * ```
 */
export function generateDmsTimeseriesFusionUrl(
  externalId: string,
  instanceSpace: string,
  viewSpace = getCogniteTimeSeriesView().space,
  viewVersion = "v1",
  viewExternalId = "CogniteTimeSeries",
  options: FusionUrlOptions = {}
): string {
  const encodedInstanceSpace = encodeURIComponent(instanceSpace);
  const encodedExternalId = encodeURIComponent(externalId);
  const encodedViewSpace = encodeURIComponent(viewSpace);
  const encodedViewVersion = encodeURIComponent(viewVersion);
  const encodedViewExternalId = encodeURIComponent(viewExternalId);

  const path = `/search/timeseries/${encodedViewSpace}/${encodedViewVersion}/${encodedViewExternalId}/${encodedInstanceSpace}/${encodedExternalId}`;

  return buildFusionUrl(path, options);
}

/**
 * Generates a Cognite Fusion URL for a 3D model
 *
 * @param modelId - The numeric ID of the 3D model
 * @param revisionId - Optional revision ID
 * @param options - Optional URL configuration
 * @returns Full Fusion URL to the 3D model
 */
export function generate3DModelFusionUrl(
  modelId: number,
  revisionId?: number,
  options: FusionUrlOptions = {}
): string {
  let path = `/explore/3d/${modelId}`;
  if (revisionId) {
    path += `/${revisionId}`;
  }

  return buildFusionUrl(path, options);
}

/**
 * Generates a Cognite Fusion search URL for any DMS instance type.
 * Uses the unified search pattern to open an instance directly.
 *
 * @param externalId - The external ID of the instance
 * @param instanceSpace - The space where the instance is stored
 * @param viewSpace - The space containing the view definition
 * @param viewVersion - The version of the view
 * @param viewExternalId - The external ID of the view (determines resource type in Fusion)
 * @param options - Optional URL configuration
 * @returns Full Fusion URL to the instance
 *
 * @example
 * ```typescript
 * generateDmsInstanceSearchUrl(
 *   "MX-WO-NE03-1245894",
 *   "sp_instance_space",
 *   "sp_view_space",
 *   "v1",
 *   "WorkOrder"
 * )
 * // → https://org.fusion.cognite.com/project/search/...
 * ```
 */
export function generateDmsInstanceSearchUrl(
  externalId: string,
  instanceSpace: string,
  viewSpace: string,
  viewVersion: string,
  viewExternalId: string,
  options: FusionUrlOptions = {}
): string {
  const encodedInstanceSpace = encodeURIComponent(instanceSpace);
  const encodedExternalId = encodeURIComponent(externalId);
  const encodedViewSpace = encodeURIComponent(viewSpace);
  const encodedViewVersion = encodeURIComponent(viewVersion);
  const encodedViewExternalId = encodeURIComponent(viewExternalId);

  const path = `/search/${encodedViewSpace}/${encodedViewVersion}/${encodedViewExternalId}/${encodedInstanceSpace}/${encodedExternalId}`;

  return buildFusionUrl(path, options);
}
