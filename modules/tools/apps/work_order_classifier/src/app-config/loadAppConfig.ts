import { type AppConfig, assertAppConfig } from "./appConfig";
import {
	CONFIG_DATA_MODEL,
	CONFIG_INSTANCE_SPACE,
	CONFIG_NODE_EXTERNAL_ID,
	CONFIG_SCHEMA_SPACE,
	CONFIG_VIEW,
	SUPPORTED_SCHEMA_VERSION,
} from "./config-location";

export type AppConfigFailureReason =
	| "not_found"
	| "no_access"
	| "bad_schema"
	| "bad_section";

export class AppConfigLoadError extends Error {
	readonly reason: AppConfigFailureReason;

	constructor(reason: AppConfigFailureReason, message: string) {
		super(message);
		this.name = "AppConfigLoadError";
		this.reason = reason;
	}
}

export interface AppConfigHttpClient {
	project: string;
	get: <T>(
		path: string,
		options?: { params?: Record<string, string | boolean | number> }
	) => Promise<{ data: T; status: number }>;
	post: <T>(
		path: string,
		options?: {
			data?: unknown;
			params?: Record<string, string | boolean | number>;
		}
	) => Promise<{ data: T; status: number }>;
}

interface DataModelViewRef {
	space?: string;
	externalId?: string;
	version?: string;
}

interface DataModelItem {
	space?: string;
	externalId?: string;
	version?: string;
	views?: DataModelViewRef[];
}

function statusOf(error: unknown): number | undefined {
	if (error == null || typeof error !== "object") return undefined;
	if ("status" in error && typeof error.status === "number")
		return error.status;
	if ("response" in error) {
		const response = error.response;
		if (
			response != null &&
			typeof response === "object" &&
			"status" in response
		) {
			const status = response.status;
			if (typeof status === "number") return status;
		}
	}
	return undefined;
}

function isRecord(value: unknown): value is Record<string, unknown> {
	return value != null && typeof value === "object" && !Array.isArray(value);
}

async function requestOrClassify<T>(
	request: () => Promise<{ data: T; status: number }>
): Promise<T> {
	try {
		const response = await request();
		return response.data;
	} catch (error) {
		const status = statusOf(error);
		if (status === 403 || status === 401) {
			throw new AppConfigLoadError(
				"no_access",
				`No access to the config model in ${CONFIG_SCHEMA_SPACE}. Grant dataModels:read and dataModelInstances:read, then retry.`
			);
		}
		throw error;
	}
}

function viewVersionFromModel(model: DataModelItem): string {
	const view = model.views?.find(
		(item) =>
			item.externalId === CONFIG_VIEW && item.space === CONFIG_SCHEMA_SPACE
	);
	if (!view?.version) {
		throw new AppConfigLoadError(
			"not_found",
			`${CONFIG_DATA_MODEL} does not expose the ${CONFIG_VIEW} view. Deploy the work_order_classifier Toolkit module.`
		);
	}
	return view.version;
}

function propertiesFromNode(
	node: unknown,
	viewVersion: string
): Record<string, unknown> {
	if (!isRecord(node)) {
		throw new AppConfigLoadError(
			"not_found",
			`Config node ${CONFIG_NODE_EXTERNAL_ID} was not returned. Deploy the work_order_classifier Toolkit module.`
		);
	}
	const properties = node.properties;
	if (!isRecord(properties)) {
		throw new AppConfigLoadError(
			"not_found",
			`Config node ${CONFIG_NODE_EXTERNAL_ID} has no properties.`
		);
	}
	const spaceProps = properties[CONFIG_SCHEMA_SPACE];
	if (!isRecord(spaceProps)) {
		throw new AppConfigLoadError(
			"not_found",
			`Config node ${CONFIG_NODE_EXTERNAL_ID} has no properties in ${CONFIG_SCHEMA_SPACE}.`
		);
	}
	const viewKey = `${CONFIG_VIEW}/${viewVersion}`;
	const viewProps = spaceProps[viewKey];
	if (!isRecord(viewProps)) {
		throw new AppConfigLoadError(
			"not_found",
			`Config node ${CONFIG_NODE_EXTERNAL_ID} has no ${viewKey} properties.`
		);
	}
	return viewProps;
}

/**
 * Loads the latest WOCConfig_SOL view version and retrieves the config node.
 */
export async function loadAppConfig(
	client: AppConfigHttpClient
): Promise<AppConfig> {
	const project = client.project;
	const listed = await requestOrClassify(() =>
		client.get<{ items?: DataModelItem[] }>(
			`/api/v1/projects/${project}/models/datamodels`,
			{
				params: { space: CONFIG_SCHEMA_SPACE, limit: 1000, allVersions: false },
			}
		)
	);
	const model = listed.items?.find(
		(item) => item.externalId === CONFIG_DATA_MODEL
	);
	if (!model) {
		throw new AppConfigLoadError(
			"not_found",
			`Data model ${CONFIG_DATA_MODEL} was not found in ${CONFIG_SCHEMA_SPACE}. Deploy the work_order_classifier Toolkit module before opening the app.`
		);
	}
	const viewVersion = viewVersionFromModel(model);
	const retrieved = await requestOrClassify(() =>
		client.post<{ items?: unknown[] }>(
			`/api/v1/projects/${project}/models/instances/byids`,
			{
				data: {
					items: [
						{
							instanceType: "node",
							space: CONFIG_INSTANCE_SPACE,
							externalId: CONFIG_NODE_EXTERNAL_ID,
						},
					],
					sources: [
						{
							source: {
								type: "view",
								space: CONFIG_SCHEMA_SPACE,
								externalId: CONFIG_VIEW,
								version: viewVersion,
							},
						},
					],
				},
			}
		)
	);
	const node = retrieved.items?.[0];
	if (!node) {
		throw new AppConfigLoadError(
			"not_found",
			`Config node ${CONFIG_NODE_EXTERNAL_ID} was not found in ${CONFIG_INSTANCE_SPACE}. Deploy the work_order_classifier Toolkit module.`
		);
	}
	const viewProps = propertiesFromNode(node, viewVersion);
	const schemaVersion = viewProps.schemaVersion;
	if (schemaVersion !== SUPPORTED_SCHEMA_VERSION) {
		throw new AppConfigLoadError(
			"bad_schema",
			`Config schemaVersion ${String(schemaVersion)} is not supported. This app reads version ${SUPPORTED_SCHEMA_VERSION}.`
		);
	}
	const sections = Object.fromEntries(
		Object.entries(viewProps).filter(
			([key]) =>
				key !== "schemaVersion" && key !== "name" && key !== "description"
		)
	);
	const samples = sections.sampleWorkOrders;
	if (isRecord(samples) && Array.isArray(samples.items)) {
		sections.sampleWorkOrders = samples.items;
	}
	try {
		assertAppConfig(sections);
	} catch (error) {
		const message =
			error instanceof Error
				? error.message
				: "Config node has an invalid section.";
		throw new AppConfigLoadError("bad_section", message);
	}
	return sections;
}
