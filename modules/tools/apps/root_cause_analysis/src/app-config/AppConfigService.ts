import {
	type CogniteClient,
	CogniteError,
	type DataModel,
	type ViewReference,
} from "@cognite/sdk";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import { RCA_CONFIG_LOCATION } from "./config-location";
import { AppConfigError } from "./errors";
import { loadAppConfig } from "./load";
import { UNSUPPORTED_VERSION_MARKER } from "./schema";
import type { AppConfig } from "./types";

export type AppConfigLoadErrorKind =
	| "schemaMissing"
	| "notFound"
	| "forbidden"
	| "invalid"
	| "unsupportedVersion"
	| "network";

export class AppConfigLoadError extends Error {
	readonly kind: AppConfigLoadErrorKind;
	readonly issues: readonly string[];

	constructor(
		kind: AppConfigLoadErrorKind,
		message: string,
		issues: readonly string[] = []
	) {
		super(message);
		this.name = "AppConfigLoadError";
		this.kind = kind;
		this.issues = issues;
	}
}

export interface AppConfigService {
	load(): Promise<AppConfig>;
}

/** The slice of `CogniteClient` the loader uses. A `CogniteClient` satisfies it. */
export interface AppConfigClient {
	dataModels: {
		list(scope: {
			space: string;
			allVersions: boolean;
			limit: number;
			inlineViews: boolean;
		}): { autoPagingToArray(options: { limit: number }): Promise<DataModel[]> };
	};
	instances: Pick<CogniteClient["instances"], "retrieve">;
}

export function createDmsAppConfigService(
	client: AppConfigClient
): AppConfigService {
	return new DmsAppConfigService(client);
}

class DmsAppConfigService implements AppConfigService {
	constructor(private readonly client: AppConfigClient) {}

	async load(): Promise<AppConfig> {
		const view = await this.resolveView();
		let response: Awaited<ReturnType<AppConfigClient["instances"]["retrieve"]>>;
		try {
			response = await cdfTaskRunner.schedule(() =>
				this.client.instances.retrieve({
					items: [
						{
							instanceType: "node",
							space: RCA_CONFIG_LOCATION.instanceSpace,
							externalId: RCA_CONFIG_LOCATION.nodeExternalId,
						},
					],
					sources: [{ source: view }],
				})
			);
		} catch (error) {
			throw toLoadError(error);
		}

		const item = response.items[0];
		if (item?.instanceType !== "node") throw notFoundError();

		const properties =
			item.properties?.[view.space]?.[`${view.externalId}/${view.version}`];
		if (!properties) {
			throw new AppConfigLoadError(
				"invalid",
				`Config node did not include ${RCA_CONFIG_LOCATION.viewExternalId} properties.`,
				[`${RCA_CONFIG_LOCATION.viewExternalId}: properties missing`]
			);
		}

		try {
			return loadAppConfig(properties);
		} catch (error) {
			if (error instanceof AppConfigError) {
				const unsupported = error.issues.some((issue) =>
					issue.includes(UNSUPPORTED_VERSION_MARKER)
				);
				throw new AppConfigLoadError(
					unsupported ? "unsupportedVersion" : "invalid",
					error.message,
					error.issues
				);
			}
			throw toLoadError(error);
		}
	}

	private async resolveView(): Promise<ViewReference> {
		let models: DataModel[];
		try {
			models = await cdfTaskRunner.schedule(() =>
				this.client.dataModels
					.list({
						space: RCA_CONFIG_LOCATION.schemaSpace,
						allVersions: false,
						limit: 1000,
						inlineViews: true,
					})
					.autoPagingToArray({ limit: 100 })
			);
		} catch (error) {
			throw toLoadError(error);
		}

		const model = latestModel(models);
		if (!model) {
			throw new AppConfigLoadError(
				"schemaMissing",
				`Data model ${RCA_CONFIG_LOCATION.dataModelExternalId} was not found in space ${RCA_CONFIG_LOCATION.schemaSpace}.`
			);
		}

		const view = findConfigView(model);
		if (!view) {
			throw new AppConfigLoadError(
				"schemaMissing",
				`Data model ${RCA_CONFIG_LOCATION.dataModelExternalId} has no ${RCA_CONFIG_LOCATION.viewExternalId} view.`
			);
		}
		return view;
	}
}

function latestModel(models: DataModel[]): DataModel | undefined {
	return models
		.filter(
			(model) => model.externalId === RCA_CONFIG_LOCATION.dataModelExternalId
		)
		.sort((left, right) => compareVersions(left.version, right.version))
		.at(-1);
}

function compareVersions(left: string, right: string): number {
	const leftNumber = numberedVersion(left);
	const rightNumber = numberedVersion(right);
	if (leftNumber !== null && rightNumber !== null) {
		return leftNumber - rightNumber;
	}
	return left.localeCompare(right);
}

function numberedVersion(version: string): number | null {
	const match = /^v(\d+)$/.exec(version);
	return match ? Number(match[1]) : null;
}

function findConfigView(model: DataModel): ViewReference | undefined {
	for (const view of model.views ?? []) {
		if (view.externalId !== RCA_CONFIG_LOCATION.viewExternalId) continue;
		if (!("version" in view) || typeof view.version !== "string") continue;
		return {
			type: "view",
			space: view.space,
			externalId: view.externalId,
			version: view.version,
		};
	}
	return undefined;
}

function notFoundError(): AppConfigLoadError {
	return new AppConfigLoadError(
		"notFound",
		`Config node ${RCA_CONFIG_LOCATION.nodeExternalId} was not found in space ${RCA_CONFIG_LOCATION.instanceSpace}.`
	);
}

function toLoadError(error: unknown): AppConfigLoadError {
	if (error instanceof AppConfigLoadError) return error;
	const status = error instanceof CogniteError ? error.status : undefined;
	if (status === 403) {
		return new AppConfigLoadError(
			"forbidden",
			"You do not have access to read the Root Cause Analysis config."
		);
	}
	if (status === 404) return notFoundError();
	const detail = error instanceof Error ? error.message : "Unknown error";
	return new AppConfigLoadError("network", detail);
}
