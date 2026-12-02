/**
 * Cognite Fusion URL utilities for deep-linking to CDF resources.
 *
 * The Fusion host suffix, search workspace and fallback organization come from the config node.
 * URL format examples (`<fusion host>` is `<org><hostSuffix>`):
 * - File (numeric ID): https://<fusion host>/<project>/search/file/123?cluster=<cluster>
 * - DMS file instance: https://<fusion host>/<project>/search/file/{viewSpace}/{version}/{viewId}/{space}/{externalId}#preview_instance=...
 * - DMS generic view (e.g. notification): https://<fusion host>/<project>/search/{viewSpace}/{version}/{viewId}/{space}/{externalId}#preview_instance=...&searchQuery=...&searchCategory=...
 *
 * Links are built only when the org and project are known (from the Fusion URL, the options,
 * or the configured fallback organization); otherwise the generators return null and callers hide the link.
 */

import { resolveAppConfig } from "@/app-config/load";
import type { AppConfig } from "@/app-config/types";
import { getFileView } from "@/services/cdfViews";
import type { ViewRef } from "@/services/views";

interface FusionUrlOptions {
	/** Fusion subdomain (e.g., "my-org") */
	subdomain?: string;
	/** CDF cluster URL (e.g., "my-cluster.<apiHostSuffix>") */
	cluster?: string;
	/** CDF project name */
	project?: string;
	/** Workspace name (optional) */
	workspace?: string;
	/** Config to read the Fusion host and workspace from; defaults to the installed config. */
	config?: AppConfig;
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
export type DmsFusionHashStyle =
	| "typedResource"
	| "genericView"
	| "previewOnly";

export interface DmsFusionLinkConfig {
	/** When set with `typedResource`, path is `/search/{segment}/…`. Omitted for `genericView`. */
	searchSegment?: string;
	/** Fusion preview template name, e.g. "DMSFileView" or "DMSGenericView" */
	template: string;
	hashStyle: DmsFusionHashStyle;
}

interface DefaultConfig {
	subdomain?: string;
	cluster?: string;
	project?: string;
	workspace?: string;
}

function parseFusionUrlCandidate(
	hostname: string,
	pathname: string,
	search: string,
	hostSuffix: string
): DefaultConfig | null {
	const normalizedHost = hostname.toLowerCase();
	const subdomain = normalizedHost.endsWith(hostSuffix)
		? normalizedHost.slice(0, -hostSuffix.length)
		: "";
	if (!subdomain || subdomain.includes(".")) {
		return null;
	}

	const searchParams = new URLSearchParams(search);
	return {
		subdomain,
		project: pathname.match(/^\/([^/]+)/)?.[1],
		cluster: searchParams.get("cluster") || undefined,
		workspace: searchParams.get("workspace") || undefined,
	};
}

/** Reads org, project and cluster from the Fusion page or parent frame hosting the app. */
function getDefaultConfig(hostSuffix: string): DefaultConfig {
	if (typeof window === "undefined") {
		return {};
	}

	const direct = parseFusionUrlCandidate(
		window.location.hostname,
		window.location.pathname,
		window.location.search,
		hostSuffix
	);
	if (direct) return direct;

	const parentUrls = [
		typeof document !== "undefined" ? document.referrer : "",
		...(window.location.ancestorOrigins ?? []),
	];
	for (const candidate of parentUrls) {
		if (!candidate) continue;
		try {
			const parsed = new URL(candidate);
			const match = parseFusionUrlCandidate(
				parsed.hostname,
				parsed.pathname,
				parsed.search,
				hostSuffix
			);
			if (match) return match;
		} catch {
			// Ignore malformed referrer or origin strings
		}
	}

	return {};
}
function resolveFusionWorkspace(
	path: string,
	options: FusionUrlOptions,
	configWorkspace: string | undefined,
	searchWorkspace: string
): string | undefined {
	if (options.workspace !== undefined) {
		return options.workspace || undefined;
	}

	if (configWorkspace) {
		return configWorkspace;
	}

	if (path.startsWith("/search")) {
		return searchWorkspace;
	}

	return undefined;
}

function buildFusionUrl(
	path: string,
	options: FusionUrlOptions = {}
): string | null {
	const { fusion } = resolveAppConfig(options.config);
	const config = getDefaultConfig(fusion.hostSuffix);
	const subdomain =
		options.subdomain ||
		config.subdomain ||
		fusion.fallbackOrganization ||
		undefined;
	const project = options.project || config.project;
	const cluster = options.cluster || config.cluster;
	if (!subdomain || !project) {
		return null;
	}
	const workspace = resolveFusionWorkspace(
		path,
		options,
		config.workspace,
		fusion.searchWorkspace
	);

	const baseUrl = `https://${subdomain}${fusion.hostSuffix}/${project}${path}`;

	const params = new URLSearchParams();
	if (cluster) params.set("cluster", cluster);
	if (workspace) params.set("workspace", workspace);

	const queryString = params.toString();
	return queryString ? `${baseUrl}?${queryString}` : baseUrl;
}

function generateFileFusionUrl(
	fileId: number | string,
	options: FileUrlOptions = {}
): string | null {
	const numericFileId =
		typeof fileId === "string" ? Number.parseInt(fileId, 10) : fileId;
	const baseUrl = buildFusionUrl(`/search/file/${numericFileId}`, options);
	if (!baseUrl) {
		return null;
	}

	const hashParts: string[] = [];

	if (options.searchQuery) {
		hashParts.push(`searchCategory=${encodeURIComponent('"file"')}`);
		hashParts.push(
			`searchQuery=${encodeURIComponent(`"${options.searchQuery}"`)}`
		);
	}

	if (options.openPreview !== false) {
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

function buildDmsSearchPath(
	externalId: string,
	instanceSpace: string,
	view: ViewRef,
	linkConfig: DmsFusionLinkConfig
): string {
	const instancePath = `${view.space}/${view.version}/${view.externalId}/${instanceSpace}/${externalId}`;

	if (linkConfig.hashStyle === "genericView" || !linkConfig.searchSegment) {
		return `/search/${instancePath}`;
	}

	return `/search/${linkConfig.searchSegment}/${instancePath}`;
}

function buildDmsPreviewHash(
	externalId: string,
	instanceSpace: string,
	view: ViewRef,
	linkConfig: DmsFusionLinkConfig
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
		case "genericView": {
			const searchQueryPart = `searchQuery=${encodeURIComponent(`"${externalId}"`)}`;
			return [previewInstancePart, searchQueryPart, searchCategoryPart].join(
				"&"
			);
		}
		case "typedResource": {
			const searchQueryPart = `searchQuery=${encodeURIComponent('""')}`;
			return [searchQueryPart, searchCategoryPart, previewInstancePart].join(
				"&"
			);
		}
		case "previewOnly":
			return [searchCategoryPart, previewInstancePart].join("&");
	}
}

export function generateDmsInstanceFusionUrl(
	externalId: string,
	instanceSpace: string,
	view: ViewRef,
	linkConfig: DmsFusionLinkConfig,
	options: FusionUrlOptions = {}
): string | null {
	const path = buildDmsSearchPath(externalId, instanceSpace, view, linkConfig);
	const baseUrl = buildFusionUrl(path, options);
	if (!baseUrl) {
		return null;
	}
	const hash = buildDmsPreviewHash(externalId, instanceSpace, view, linkConfig);
	return `${baseUrl}#${hash}`;
}

export function generateDmsFileFusionUrl(
	externalId: string,
	instanceSpace: string,
	viewSpace?: string,
	viewVersion?: string,
	viewExternalId?: string,
	options: FusionUrlOptions = {}
): string | null {
	const defaultFileView = getFileView(options.config);
	return generateDmsInstanceFusionUrl(
		externalId,
		instanceSpace,
		{
			type: "view",
			space: viewSpace ?? defaultFileView.space,
			version: viewVersion ?? defaultFileView.version,
			externalId: viewExternalId ?? defaultFileView.externalId,
		},
		{
			searchSegment: "file",
			template: "DMSFileView",
			hashStyle: "previewOnly",
		},
		options
	);
}

export function generateFilePreviewUrl(
	fileId: number | string,
	fileName?: string,
	options: FusionUrlOptions = {}
): string | null {
	return generateFileFusionUrl(fileId, {
		...options,
		searchQuery: fileName,
		openPreview: true,
	});
}
