/**
 * Eval set service – add to eval set, get size, get YAML content.
 * Uses CDF Files API via SDK (files.retrieve, getDownloadUrls, upload) and js-yaml.
 */

import type { CogniteClient } from "@cognite/sdk";
import { dump as dumpYaml, load as loadYaml } from "js-yaml";
import { getAppConfig } from "@/app-config/runtime";
import { downloadCdfFileText, getClientConfigOrNull } from "@/utils/api";
import { withCdfThrottle } from "@/utils/cdf-request";
import {
	constructAgentMessageText,
	filterFailureModesByAssetClass,
} from "../lib/classifier";
import type { ConfigData, WorkOrder } from "../types";

function getDefaultExternalIdForEvalSet(project: string, base: string): string {
	const clean = project.toLowerCase().replace(/[\s-]+/g, "_");
	return `${clean}_${base}`;
}

interface EvalSetData {
	author?: string;
	evaluator?: { model?: string };
	target?: { type: string; agent_external_id: string };
	tests: Record<string, { steps: string[]; expected_results: string[] }>;
}

async function loadEvalSetFromCdf(
	client: CogniteClient | null,
	evalExternalIdBase: string
): Promise<EvalSetData | null> {
	if (!client) return null;
	const cfg = getClientConfigOrNull(client);
	if (!cfg) return null;
	const externalId = getDefaultExternalIdForEvalSet(
		cfg.project,
		evalExternalIdBase
	);
	// 404 returns null (fresh eval set); any other failure throws so callers never overwrite history.
	const yamlText = await downloadCdfFileText(client, externalId);
	if (!yamlText) return null;
	let parsed: unknown;
	try {
		parsed = loadYaml(yamlText);
	} catch {
		throw new Error("Invalid eval set YAML format");
	}
	if (parsed == null || typeof parsed !== "object") {
		throw new Error("Invalid eval set YAML format");
	}
	return parsed as EvalSetData;
}

async function saveEvalSetToCdf(
	client: CogniteClient | null,
	evalData: EvalSetData,
	evalExternalIdBase: string
): Promise<void> {
	if (!client) throw new Error("Client not available");
	const cfg = getClientConfigOrNull(client);
	if (!cfg) throw new Error("Client not available");
	const externalId = getDefaultExternalIdForEvalSet(
		cfg.project,
		evalExternalIdBase
	);
	const yamlContent = dumpYaml(evalData, { lineWidth: -1, noRefs: true });
	await withCdfThrottle(() =>
		client.files.upload(
			{
				externalId,
				name: `${evalExternalIdBase}.yaml`,
				mimeType: "text/yaml",
				metadata: { type: "work_order_classifier_eval_set" },
			},
			yamlContent,
			true, // overwrite
			false // waitUntilAcknowledged
		)
	);
}

export async function addToEvalSet(
	client: CogniteClient | null,
	config: ConfigData,
	workOrderData: WorkOrder,
	classificationData: { failure_mode_name: string; reasoning: string },
	classifiedText: string,
	agentModel: string,
	agentExternalId: string,
	evalExternalIdBase: string = getAppConfig().evalSet.externalIdBase
): Promise<{
	success: boolean;
	message: string;
	test_name?: string;
	total_tests?: number;
}> {
	try {
		const testName = getTestNameForWorkOrder(workOrderData);
		const assetClass = workOrderData.asset_class ?? "Unknown";
		const failureModes = config.failure_modes ?? [];
		const filtered = filterFailureModesByAssetClass(failureModes, assetClass);
		const messageText = constructAgentMessageText(classifiedText, filtered);
		const testEntry = {
			steps: [messageText],
			expected_results: [
				`Classification: ${classificationData.failure_mode_name}`,
				`Reasoning: ${classificationData.reasoning}`,
			],
		};
		let evalData = await loadEvalSetFromCdf(client, evalExternalIdBase);
		if (!evalData) {
			evalData = {
				author: "Work Order Classifier",
				evaluator: { model: agentModel },
				target: { type: "atlas-agent", agent_external_id: agentExternalId },
				tests: {},
			};
		}
		if (!evalData.tests) evalData.tests = {};
		evalData.tests[testName] = testEntry;
		await saveEvalSetToCdf(client, evalData, evalExternalIdBase);
		return {
			success: true,
			message: `Added to eval set! Test: ${testName}`,
			test_name: testName,
			total_tests: Object.keys(evalData.tests).length,
		};
	} catch (e) {
		return {
			success: false,
			message: e instanceof Error ? e.message : String(e),
		};
	}
}

/**
 * Load eval set test names from CDF in a single call.
 * Returns the set of test name keys — used for both size and membership checks.
 */
export async function getEvalSetTestNames(
	client: CogniteClient | null,
	evalExternalIdBase: string = getAppConfig().evalSet.externalIdBase
): Promise<Set<string>> {
	try {
		const data = await loadEvalSetFromCdf(client, evalExternalIdBase);
		if (!data?.tests) return new Set();
		return new Set(Object.keys(data.tests));
	} catch {
		return new Set();
	}
}

export function getTestNameForWorkOrder(workOrder: WorkOrder): string {
	const space = workOrder.space?.trim();
	const idPart =
		workOrder.externalId?.trim() || workOrder.id?.trim() || "unknown";
	return space ? `work_order_${space}_${idPart}` : `work_order_${idPart}`;
}

export async function getEvalSetYamlContent(
	client: CogniteClient | null,
	evalExternalIdBase: string = getAppConfig().evalSet.externalIdBase
): Promise<string | null> {
	const data = await loadEvalSetFromCdf(client, evalExternalIdBase);
	if (!data) return null;
	return dumpYaml(data, { lineWidth: -1, noRefs: true });
}
