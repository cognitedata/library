/**
 * Cognite Fusion URL utilities for deep-linking to CDF resources.
 *
 * URL format examples:
 * - File (numeric ID): https://cog-demos.fusion.cognite.com/atlas-demo/search/file/123?cluster=az-eastus-1.cognitedata.com
 * - DMS file instance: https://cog-demos.fusion.cognite.com/atlas-demo/search/file/{viewSpace}/{version}/{viewId}/{space}/{externalId}#preview_instance=...
 * - DMS generic view (e.g. notification): https://cog-demos.fusion.cognite.com/atlas-demo/search/{viewSpace}/{version}/{viewId}/{space}/{externalId}#preview_instance=…&searchQuery=…&searchCategory=…
 */

import appConfig from '../../app.json';

import { FILE_VIEW } from '@/services/cdfViews';
import type { ViewRef } from '@/services/views';

interface FusionUrlOptions {
  /** Fusion subdomain (e.g., "cog-demos", "westeurope-1") */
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

/**
 * Fusion uses two DMS deep-link shapes:
 * - `typedResource`: `/search/{segment}/{view}/…` + `searchQuery=""` first in hash (assets, equipment)
 * - `genericView`: `/search/{view}/…` (no segment) + `searchQuery="{externalId}"` after preview_instance (notifications)
 * - `previewOnly`: file DMS hash without searchQuery
 */
export type DmsFusionHashStyle = 'typedResource' | 'genericView' | 'previewOnly';

export interface DmsFusionLinkConfig {
  /** When set with `typedResource`, path is `/search/{segment}/…`. Omitted for `genericView`. */
  searchSegment?: string;
  /** Fusion preview template name, e.g. "DMSFileView" or "DMSGenericView" */
  template: string;
  hashStyle: DmsFusionHashStyle;
}

const FUSION_DOMAIN = 'fusion.cognite.com';

/** Fusion Search fallback workspace when not embedded in Fusion. */
const FUSION_SEARCH_WORKSPACE = 'industrial-tools';

function extractClusterFromBaseUrl(baseUrl: string): string {
  try {
    const url = new URL(baseUrl);
    return url.hostname;
  } catch {
    return baseUrl.replace(/^https?:\/\//, '').replace(/\/$/, '');
  }
}

function getClusterFromConfig(): string {
  const deployment = appConfig.deployments?.[0];

  if (deployment && 'cluster' in deployment && deployment.cluster) {
    const cluster = deployment.cluster as string;
    if (cluster.includes('.')) {
      return cluster;
    }
    return `${cluster}.cognitedata.com`;
  }

  if (deployment?.baseUrl) {
    return extractClusterFromBaseUrl(deployment.baseUrl);
  }

  return 'az-eastus-1.cognitedata.com';
}

const deployment = appConfig.deployments?.[0];
const APP_CONFIG = {
  org: deployment?.org || 'cog-demos',
  project: deployment?.project || '',
  cluster: getClusterFromConfig(),
};

function getDefaultConfig(): {
  subdomain: string;
  cluster: string;
  project: string;
  workspace?: string;
} {
  if (typeof window !== 'undefined') {
    const hostname = window.location.hostname;
    const searchParams = new URLSearchParams(window.location.search);

    if (hostname.includes('fusion.cognite.com')) {
      const subdomainMatch = hostname.match(/^([^.]+)\.fusion\.cognite\.com/);
      const pathMatch = window.location.pathname.match(/^\/([^/]+)/);
      const cluster = searchParams.get('cluster') || APP_CONFIG.cluster;
      const workspace = searchParams.get('workspace') || undefined;

      if (subdomainMatch && pathMatch) {
        return {
          subdomain: subdomainMatch[1],
          project: pathMatch[1],
          cluster,
          workspace,
        };
      }
    }
  }

  return {
    subdomain: APP_CONFIG.org,
    cluster: APP_CONFIG.cluster,
    project: APP_CONFIG.project,
    workspace: undefined,
  };
}

function resolveFusionWorkspace(
  path: string,
  options: FusionUrlOptions,
  configWorkspace?: string,
): string | undefined {
  if (options.workspace !== undefined) {
    return options.workspace || undefined;
  }

  if (configWorkspace) {
    return configWorkspace;
  }

  if (path.startsWith('/search')) {
    return FUSION_SEARCH_WORKSPACE;
  }

  return undefined;
}

function buildFusionUrl(path: string, options: FusionUrlOptions = {}): string {
  const config = getDefaultConfig();
  const subdomain = options.subdomain || config.subdomain;
  const project = options.project || config.project;
  const cluster = options.cluster || config.cluster;
  const workspace = resolveFusionWorkspace(path, options, config.workspace);

  const baseUrl = `https://${subdomain}.${FUSION_DOMAIN}/${project}${path}`;

  const params = new URLSearchParams();
  if (cluster) params.set('cluster', cluster);
  if (workspace) params.set('workspace', workspace);

  const queryString = params.toString();
  return queryString ? `${baseUrl}?${queryString}` : baseUrl;
}

function generateFileFusionUrl(
  fileId: number | string,
  options: FileUrlOptions = {},
): string {
  const numericFileId =
    typeof fileId === 'string' ? Number.parseInt(fileId, 10) : fileId;
  const baseUrl = buildFusionUrl(`/search/file/${numericFileId}`, options);

  const hashParts: string[] = [];

  if (options.searchQuery) {
    hashParts.push(`searchCategory=${encodeURIComponent('"file"')}`);
    hashParts.push(
      `searchQuery=${encodeURIComponent(`"${options.searchQuery}"`)}`,
    );
  }

  if (options.openPreview !== false) {
    const previewInstance = JSON.stringify({
      id: numericFileId,
      type: 'file',
    });
    hashParts.push(`preview_instance=${encodeURIComponent(previewInstance)}`);
  }

  if (hashParts.length > 0) {
    return `${baseUrl}#${hashParts.join('&')}`;
  }

  return baseUrl;
}

function buildDmsSearchPath(
  externalId: string,
  instanceSpace: string,
  view: ViewRef,
  linkConfig: DmsFusionLinkConfig,
): string {
  const instancePath = `${view.space}/${view.version}/${view.externalId}/${instanceSpace}/${externalId}`;

  if (linkConfig.hashStyle === 'genericView' || !linkConfig.searchSegment) {
    return `/search/${instancePath}`;
  }

  return `/search/${linkConfig.searchSegment}/${instancePath}`;
}

function buildDmsPreviewHash(
  externalId: string,
  instanceSpace: string,
  view: ViewRef,
  linkConfig: DmsFusionLinkConfig,
): string {
  const previewInstance = JSON.stringify({
    view: {
      externalId: view.externalId,
      version: view.version,
      space: view.space,
    },
    instance: { externalId, space: instanceSpace },
    template: linkConfig.template,
  });

  const searchCategory = `"${view.space}.${view.version}.${view.externalId}"`;
  const previewInstancePart = `preview_instance=${encodeURIComponent(previewInstance)}`;
  const searchCategoryPart = `searchCategory=${encodeURIComponent(searchCategory)}`;

  switch (linkConfig.hashStyle) {
    case 'genericView': {
      const searchQueryPart = `searchQuery=${encodeURIComponent(`"${externalId}"`)}`;
      return [previewInstancePart, searchQueryPart, searchCategoryPart].join('&');
    }
    case 'typedResource': {
      const searchQueryPart = `searchQuery=${encodeURIComponent('""')}`;
      return [searchQueryPart, searchCategoryPart, previewInstancePart].join('&');
    }
    case 'previewOnly':
      return [searchCategoryPart, previewInstancePart].join('&');
  }
}

export function generateDmsInstanceFusionUrl(
  externalId: string,
  instanceSpace: string,
  view: ViewRef,
  linkConfig: DmsFusionLinkConfig,
  options: FusionUrlOptions = {},
): string {
  const path = buildDmsSearchPath(externalId, instanceSpace, view, linkConfig);
  const baseUrl = buildFusionUrl(path, options);
  const hash = buildDmsPreviewHash(externalId, instanceSpace, view, linkConfig);
  return `${baseUrl}#${hash}`;
}

export function generateDmsFileFusionUrl(
  externalId: string,
  instanceSpace: string,
  viewSpace: string = FILE_VIEW.space,
  viewVersion: string = FILE_VIEW.version,
  viewExternalId: string = FILE_VIEW.externalId,
  options: FusionUrlOptions = {},
): string {
  return generateDmsInstanceFusionUrl(
    externalId,
    instanceSpace,
    {
      type: 'view',
      space: viewSpace,
      version: viewVersion,
      externalId: viewExternalId,
    },
    { searchSegment: 'file', template: 'DMSFileView', hashStyle: 'previewOnly' },
    options,
  );
}

export function generateFilePreviewUrl(
  fileId: number | string,
  fileName?: string,
  options: FusionUrlOptions = {},
): string {
  return generateFileFusionUrl(fileId, {
    ...options,
    searchQuery: fileName,
    openPreview: true,
  });
}
