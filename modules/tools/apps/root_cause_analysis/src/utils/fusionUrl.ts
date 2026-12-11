/**
 * Cognite Fusion URL utilities for deep-linking to CDF resources.
 *
 * The Fusion host suffix, search workspace and fallback organization come from the config node.
 * URL format examples (`<fusion host>` is `<org><hostSuffix>`):
 * - DMS file instance: https://<fusion host>/<project>/search/file/{viewSpace}/{version}/{viewId}/{space}/{externalId}#searchCategory=...&preview_instance=...
 * - DMS generic view (e.g. notification): https://<fusion host>/<project>/search/{viewSpace}/{version}/{viewId}/{space}/{externalId}#preview_instance=...&searchQuery=...&searchCategory=...
 *
 * Links are built only when the org and project are known (from the Fusion URL, the options,
 * or the configured fallback organization); otherwise the generators return null and callers hide the link.
 */

import { resolveAppConfig } from "@/app-config/load";
import type { AppConfig } from "@/app-config/types";
import { getInstanceKindView, getRelatedAssetView } from "@/services/cdfViews";
import type { EvidencePreviewTarget } from "@/services/dataRetrievalTypes";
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
	options: FusionUrlOptions = {},
	extraParams?: Record<string, string>,
	pageConfig?: DefaultConfig
): string | null {
	const { fusion } = resolveAppConfig(options.config);
	const config = pageConfig ?? getDefaultConfig(fusion.hostSuffix);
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
	if (extraParams) {
		for (const [key, value] of Object.entries(extraParams)) {
			params.set(key, value);
		}
	}
	if (cluster) params.set("cluster", cluster);
	if (workspace) params.set("workspace", workspace);

	const queryString = params.toString();
	return queryString ? `${baseUrl}?${queryString}` : baseUrl;
}

/** Build a Fusion deep link to an Industrial Canvas; returns undefined when org, project, or cluster is unknown. */
export function buildCanvasFusionUrl(
	canvasId: string,
	options: FusionUrlOptions = {}
): string | undefined {
	const { fusion } = resolveAppConfig(options.config);
	const pageConfig = getDefaultConfig(fusion.hostSuffix);
	const cluster = options.cluster || pageConfig.cluster;
	if (!cluster) {
		return undefined;
	}
	return (
		buildFusionUrl(
			"/industrial-canvas/canvas",
			{
				...options,
				cluster,
				workspace: options.workspace ?? fusion.canvasWorkspace,
			},
			{ canvasId },
			pageConfig
		) ?? undefined
	);
}

function buildDmsSearchPath(
	externalId: string,
	instanceSpace: string,
	view: ViewRef,
	isFile: boolean
): string {
	const instancePath = `${view.space}/${view.version}/${view.externalId}/${instanceSpace}/${externalId}`;
	return isFile ? `/search/file/${instancePath}` : `/search/${instancePath}`;
}

function buildDmsPreviewHash(
	externalId: string,
	instanceSpace: string,
	view: ViewRef,
	isFile: boolean
): string {
	const previewInstance = JSON.stringify({
		view: {
			externalId: view.externalId,
			version: view.version,
			space: view.space,
		},
		instance: { externalId, space: instanceSpace },
		template: isFile ? "DMSFileView" : "DMSGenericView",
	});

	const searchCategory = `"${view.space}.${view.version}.${view.externalId}"`;
	const previewInstancePart = `preview_instance=${encodeURIComponent(previewInstance)}`;
	const searchCategoryPart = `searchCategory=${encodeURIComponent(searchCategory)}`;

	if (isFile) {
		return [searchCategoryPart, previewInstancePart].join("&");
	}

	const searchQueryPart = `searchQuery=${encodeURIComponent(`"${externalId}"`)}`;
	return [previewInstancePart, searchQueryPart, searchCategoryPart].join("&");
}

export function generateDmsInstanceFusionUrl(
	externalId: string,
	instanceSpace: string,
	view: ViewRef,
	isFile: boolean = false,
	options: FusionUrlOptions = {}
): string | null {
	const path = buildDmsSearchPath(externalId, instanceSpace, view, isFile);
	const baseUrl = buildFusionUrl(path, options);
	if (!baseUrl) {
		return null;
	}
	const hash = buildDmsPreviewHash(externalId, instanceSpace, view, isFile);
	return `${baseUrl}#${hash}`;
}

const EVIDENCE_KIND_VIEW: Record<
	Exclude<EvidencePreviewTarget["kind"], "relatedAsset">,
	(config?: AppConfig) => ViewRef
> = {
	file: (config) => getInstanceKindView("file", config),
	notification: (config) => getInstanceKindView("notification", config),
	workOrder: (config) => getInstanceKindView("workOrder", config),
	timeSeries: (config) => getInstanceKindView("timeSeries", config),
};

function resolveEvidenceView(
	preview: EvidencePreviewTarget,
	config?: AppConfig
): ViewRef | null {
	if (preview.kind === "relatedAsset") {
		return getRelatedAssetView(preview.ref.type, config);
	}
	const getView = EVIDENCE_KIND_VIEW[preview.kind];
	return getView ? getView(config) : null;
}

export function getEvidencePreviewFusionUrl(
	preview: EvidencePreviewTarget,
	options: FusionUrlOptions = {}
): string | null {
	const { externalId, space } = preview.ref;
	if (!externalId || !space) {
		return null;
	}
	const view = resolveEvidenceView(preview, options.config);
	if (!view) {
		return null;
	}
	return generateDmsInstanceFusionUrl(
		externalId,
		space,
		view,
		preview.kind === "file",
		options
	);
}
