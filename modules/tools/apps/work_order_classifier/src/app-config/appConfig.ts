/**
 * Runtime application config loaded from the CDF config node.
 * The shape matches the former `app.json` `config` object.
 */

import type { ConfigData } from "../types";

interface AgentRuntimeVersion {
	version: string;
	releaseStage: "stable" | "preview";
	visibility: "public" | "hidden";
}

export interface AppConfig {
	agent: {
		name: string;
		description: string;
		fallbackModel: string;
		instructions: string;
		fallbackRuntimeVersions: AgentRuntimeVersion[];
		/** Present on the toolkit node so the agent file and the app share one suffix. */
		externalIdSuffix?: string;
		runtimeVersion?: string;
	};
	sampleConfig: Record<string, unknown>;
	sampleWorkOrders: { label: string; text: string }[];
	defaults: ConfigData;
	dataModel: {
		defaultSpace: string;
		defaultVersion: string;
	};
	workOrders: {
		defaultPathToAssetClass: string;
		resultSetName: string;
		extraDisplayProperties: string[];
		emptyLookupFields: string[];
	};
	fetch: {
		lookupLimit: number;
		pageLimit: number;
	};
	api: {
		cdfApiVersion: string;
		defaultBaseUrl: string;
		maxMessagesPerTurn: number;
		agentsCacheTtlMs: number;
	};
	cache: {
		shortMs: number;
		mediumMs: number;
		longMs: number;
		veryLongMs: number;
	};
	evalSet: {
		externalIdBase: string;
	};
}

const REQUIRED_KEYS = [
	"agent",
	"sampleConfig",
	"sampleWorkOrders",
	"defaults",
	"dataModel",
	"workOrders",
	"fetch",
	"api",
	"cache",
	"evalSet",
] as const;

const REQUIRED_NESTED: Record<
	(typeof REQUIRED_KEYS)[number],
	readonly string[]
> = {
	agent: [
		"name",
		"description",
		"fallbackModel",
		"instructions",
		"fallbackRuntimeVersions",
	],
	sampleConfig: ["asset_classes", "failure_modes"],
	sampleWorkOrders: [],
	defaults: [
		"header_color",
		"header_text_color",
		"work_order_view_external_id",
		"work_order_text_fields",
		"work_order_lookup_fields",
	],
	dataModel: ["defaultSpace", "defaultVersion"],
	workOrders: [
		"defaultPathToAssetClass",
		"resultSetName",
		"extraDisplayProperties",
		"emptyLookupFields",
	],
	fetch: ["lookupLimit", "pageLimit"],
	api: [
		"cdfApiVersion",
		"defaultBaseUrl",
		"maxMessagesPerTurn",
		"agentsCacheTtlMs",
	],
	cache: ["shortMs", "mediumMs", "longMs", "veryLongMs"],
	evalSet: ["externalIdBase"],
};

const POSITIVE_INTEGER_KEYS = {
	fetch: ["lookupLimit", "pageLimit"],
	api: ["maxMessagesPerTurn"],
} as const;

const NON_NEGATIVE_KEYS = {
	api: ["agentsCacheTtlMs"],
	cache: ["shortMs", "mediumMs", "longMs", "veryLongMs"],
} as const;

function isRecord(value: unknown): value is Record<string, unknown> {
	return value != null && typeof value === "object" && !Array.isArray(value);
}

function assertNumbers(
	root: Record<string, unknown>,
	rules: Record<string, readonly string[]>,
	isValid: (value: unknown) => boolean,
	expected: string
): void {
	for (const [sectionName, keys] of Object.entries(rules)) {
		const section = root[sectionName];
		if (!isRecord(section)) continue;
		for (const key of keys) {
			if (!isValid(section[key])) {
				throw new Error(
					`config node ${sectionName}.${key} must be ${expected}, got ${JSON.stringify(section[key])}`
				);
			}
		}
	}
}

/**
 * Checks that a config node has the keys the app reads and that the numeric
 * limits are numbers. Throws a message that names the offending key.
 */
export function assertAppConfig(value: unknown): asserts value is AppConfig {
	if (!isRecord(value)) {
		throw new Error("config node is missing a config object");
	}

	for (const key of REQUIRED_KEYS) {
		const section = value[key];
		if (section == null) {
			throw new Error(`config node is missing required key "${key}"`);
		}
		if (key === "sampleWorkOrders") {
			if (!Array.isArray(section)) {
				throw new Error('config node key "sampleWorkOrders" must be an array');
			}
			continue;
		}
		if (!isRecord(section)) {
			throw new Error(`config node key "${key}" must be an object`);
		}
		for (const nestedKey of REQUIRED_NESTED[key]) {
			if (section[nestedKey] == null) {
				throw new Error(
					`config node ${key} is missing required key "${nestedKey}"`
				);
			}
		}
	}

	assertNumbers(
		value,
		POSITIVE_INTEGER_KEYS,
		(n) => typeof n === "number" && Number.isInteger(n) && n > 0,
		"a positive integer"
	);
	assertNumbers(
		value,
		NON_NEGATIVE_KEYS,
		(n) => typeof n === "number" && Number.isFinite(n) && n >= 0,
		"a non-negative number"
	);
}
