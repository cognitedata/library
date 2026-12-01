/**
 * Config CDF service – load/save config to CDF Files.
 * Uses SDK (files.retrieve, getDownloadUrls, upload) for CDF Files API.
 */

import type { CogniteClient } from "@cognite/sdk";
import { downloadCdfFileText, getClientConfigOrNull } from "@/utils/api";
import { withCdfThrottle } from "@/utils/cdf-request";
import type { ConfigData } from "../types";
import { configFromDict, configToDict } from "../types";

function getDefaultExternalId(project: string): string {
	const clean = project.toLowerCase().replace(/-/g, "_").replace(/ /g, "_");
	return `work_order_config_${clean || "default"}`;
}

export async function loadConfigFromCdf(
	client: CogniteClient | null
): Promise<ConfigData | null> {
	if (!client) return null;
	const cfg = getClientConfigOrNull(client);
	if (!cfg) return null;
	const externalId = getDefaultExternalId(cfg.project);
	const text = await downloadCdfFileText(client, externalId);
	if (!text) return null;
	const parsed = JSON.parse(text) as unknown;
	if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
		throw new Error("Saved configuration file is not a JSON object");
	}
	return configFromDict(parsed as Record<string, unknown>);
}

export async function saveConfigToCdf(
	client: CogniteClient | null,
	config: ConfigData
): Promise<string | null> {
	if (!client) return null;
	const cfg = getClientConfigOrNull(client);
	if (!cfg) return null;
	const externalId = getDefaultExternalId(cfg.project);
	const configJson = JSON.stringify(configToDict(config), null, 2);
	await withCdfThrottle(() =>
		client.files.upload(
			{
				externalId,
				name: `${externalId}.json`,
				mimeType: "application/json",
				metadata: {
					type: "work_order_classifier_config",
					created_by: "work_order_classifier_app",
					last_updated: config.last_updated ?? new Date().toISOString(),
				},
				source: "work_order_classifier",
			},
			configJson,
			true, // overwrite
			false // waitUntilAcknowledged
		)
	);
	return externalId;
}
