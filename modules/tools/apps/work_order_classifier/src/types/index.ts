/**
 * Work Order Classifier – shared types
 * Mirrors Python models (AssetClass, FailureMode) and Config shape.
 */

import { getAppConfig } from "@/app-config/runtime";
import type { ViewReference } from "../utils/cdf";

interface AssetClass {
	name: string;
	description: string | null;
	externalId?: string | null;
}

export interface FailureMode {
	name: string;
	description: string;
	relevant_asset_classes: string[];
	externalId?: string | null;
}

export interface ConfigData {
	asset_classes: AssetClass[];
	failure_modes: FailureMode[];
	header_color: string | null;
	logo_url: string | null;
	header_text_color: string | null;
	model_space: string | null;
	/** @deprecated Unused. Read from legacy saved configs for tolerance only; never written. */
	model_external_id?: string | null;
	model_version: string | null;
	asset_class_external_id: string | null;
	work_order_view_external_id: string | null;
	work_order_instance_space: string | null;
	work_order_text_fields: string[];
	work_order_classification_field: string | null;
	work_order_lookup_fields: string[];
	/** @deprecated Unused. Read from legacy saved configs for tolerance only; never written. */
	work_orders_query?: string | null;
	path_to_asset_class_work_orders: string | null;
	/** Optional views for related nodes when path_to_asset_class traverses relations. Length = path segments - 1 (e.g. "assets,assetClass,name" needs 2 views: asset view, asset class view). */
	path_to_asset_class_related_views?: ViewReference[] | null;
	/** @deprecated Unused. Read from legacy saved configs for tolerance only; never written. */
	work_orders_filter?: string | null;
	last_updated: string | null;
}

export interface WorkOrder {
	externalId?: string;
	id?: string;
	name?: string;
	text?: string;
	description?: string;
	asset_class?: string;
	space?: string;
	[key: string]: unknown;
}

export interface ClassificationResult {
	failure_mode_external_id?: string;
	failure_mode_name?: string;
	reasoning?: string;
	error?: string;
}

export interface RawAgentResponse {
	text?: string;
	filtering_metadata?: {
		total_failure_modes: number;
		filtered_failure_modes: number;
		asset_class_used: string;
		was_filtered: boolean;
	};
	error?: string;
}

/** Default config shape for new/empty config. Values live on the config node `defaults` section. */
export function getDefaultConfig(): ConfigData {
	return getAppConfig().defaults;
}

export const DEFAULT_CONFIG: ConfigData = new Proxy({} as ConfigData, {
	get(_target, property) {
		return getDefaultConfig()[property as keyof ConfigData];
	},
	ownKeys() {
		return Reflect.ownKeys(getDefaultConfig());
	},
	getOwnPropertyDescriptor(_target, property) {
		return {
			configurable: true,
			enumerable: true,
			value: getDefaultConfig()[property as keyof ConfigData],
		};
	},
});

function assetClassFromDict(d: Record<string, unknown>): AssetClass {
	return {
		name: String(d.name ?? ""),
		description: d.description != null ? String(d.description) : "",
		externalId: d.externalId != null ? String(d.externalId) : null,
	};
}

function failureModeFromDict(d: Record<string, unknown>): FailureMode {
	const raw = d.relevant_asset_classes ?? d.relevantAssetClasses;
	const list = Array.isArray(raw) ? raw : [];
	return {
		name: String(d.name ?? ""),
		description: String(d.description ?? ""),
		relevant_asset_classes: list.map(String),
		externalId:
			(d.externalId ?? d.external_id) != null
				? String((d.externalId ?? d.external_id) as string)
				: null,
	};
}

function parseRelatedViews(
	raw: unknown
): ConfigData["path_to_asset_class_related_views"] {
	if (!Array.isArray(raw)) return undefined;
	const out: ViewReference[] = [];
	for (const item of raw) {
		if (item == null || typeof item !== "object") continue;
		const o = item as Record<string, unknown>;
		if (
			typeof o.space === "string" &&
			typeof o.externalId === "string" &&
			typeof o.version === "string"
		) {
			out.push({
				space: o.space,
				externalId: o.externalId,
				version: o.version,
			});
		}
	}
	return out.length > 0 ? out : undefined;
}

function isRecord(value: unknown): value is Record<string, unknown> {
	return value != null && typeof value === "object" && !Array.isArray(value);
}

function recordsFrom(raw: unknown): Record<string, unknown>[] {
	return Array.isArray(raw) ? raw.filter(isRecord) : [];
}

/**
 * Parses a raw JSON dict (saved CDF file, localStorage, or import) into a ConfigData.
 *
 * Tolerant of corrupt shapes: non-array lists and non-object entries are dropped
 * instead of throwing. Legacy `model_external_id`, `work_orders_query` and
 * `work_orders_filter` are still read so old files load, but `configToDict`
 * no longer writes them.
 */
export function configFromDict(data: Record<string, unknown>): ConfigData {
	const ac = recordsFrom(data.asset_classes);
	const fm = recordsFrom(data.failure_modes);
	return {
		asset_classes: ac.map(assetClassFromDict),
		failure_modes: fm.map(failureModeFromDict),
		header_color: data.header_color != null ? String(data.header_color) : null,
		logo_url: data.logo_url != null ? String(data.logo_url) : null,
		header_text_color:
			data.header_text_color != null ? String(data.header_text_color) : null,
		model_space: data.model_space != null ? String(data.model_space) : null,
		model_external_id:
			data.model_external_id != null ? String(data.model_external_id) : null,
		model_version:
			data.model_version != null ? String(data.model_version) : null,
		asset_class_external_id:
			data.asset_class_external_id != null
				? String(data.asset_class_external_id)
				: null,
		work_order_view_external_id:
			data.work_order_view_external_id != null
				? String(data.work_order_view_external_id)
				: getAppConfig().defaults.work_order_view_external_id,
		work_order_instance_space:
			data.work_order_instance_space != null
				? String(data.work_order_instance_space)
				: null,
		work_order_text_fields: Array.isArray(data.work_order_text_fields)
			? (data.work_order_text_fields as string[]).map(String)
			: [],
		work_order_classification_field:
			data.work_order_classification_field != null
				? String(data.work_order_classification_field)
				: null,
		work_order_lookup_fields: Array.isArray(data.work_order_lookup_fields)
			? (data.work_order_lookup_fields as string[]).map(String)
			: [],
		work_orders_query:
			data.work_orders_query != null ? String(data.work_orders_query) : null,
		path_to_asset_class_work_orders:
			data.path_to_asset_class_work_orders != null
				? String(data.path_to_asset_class_work_orders)
				: null,
		path_to_asset_class_related_views: parseRelatedViews(
			data.path_to_asset_class_related_views
		),
		work_orders_filter:
			data.work_orders_filter != null ? String(data.work_orders_filter) : null,
		last_updated: data.last_updated != null ? String(data.last_updated) : null,
	};
}

export function configToDict(config: ConfigData): Record<string, unknown> {
	return {
		asset_classes: config.asset_classes.map((ac) => ({
			name: ac.name,
			description: ac.description,
			externalId: ac.externalId ?? undefined,
		})),
		failure_modes: config.failure_modes.map((fm) => ({
			name: fm.name,
			description: fm.description,
			relevant_asset_classes: fm.relevant_asset_classes,
			externalId: fm.externalId ?? undefined,
		})),
		header_color: config.header_color ?? undefined,
		logo_url: config.logo_url ?? undefined,
		header_text_color: config.header_text_color ?? undefined,
		model_space: config.model_space ?? undefined,
		model_version: config.model_version ?? undefined,
		asset_class_external_id: config.asset_class_external_id ?? undefined,
		work_order_view_external_id:
			config.work_order_view_external_id ?? undefined,
		work_order_instance_space: config.work_order_instance_space ?? undefined,
		work_order_text_fields: config.work_order_text_fields,
		work_order_classification_field:
			config.work_order_classification_field ?? undefined,
		work_order_lookup_fields: config.work_order_lookup_fields,
		path_to_asset_class_work_orders:
			config.path_to_asset_class_work_orders ?? undefined,
		path_to_asset_class_related_views:
			config.path_to_asset_class_related_views ?? undefined,
		last_updated: config.last_updated ?? undefined,
	};
}
