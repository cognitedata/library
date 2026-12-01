/**
 * Factory that creates a ServiceContainer by wrapping existing service functions.
 * Uses a getClient getter so the container always reads the latest CogniteClient.
 */

import type { CogniteClient } from "@cognite/sdk";
import {
	ensureDefaultAgent,
	getAgentDetails,
	getDefaultAgentExternalId,
	getDefaultAgentInstructions,
	getSupportedModelNames,
	getSupportedRuntimeVersions,
	listAgents,
	updateAgent,
} from "./agentsService";
import {
	classifyWorkOrder,
	extractClassificationResultWithConfig,
	getWorkOrderById,
	getWorkOrdersWithAssetFilter,
	updateWorkOrderClassification,
} from "./classifierService";
import { loadConfigFromCdf, saveConfigToCdf } from "./configService";
import {
	addToEvalSet,
	getEvalSetTestNames,
	getEvalSetYamlContent,
	getTestNameForWorkOrder,
} from "./evalSetService";
import type { ServiceContainer } from "./interfaces";

export function createServiceContainer(
	getClient: () => CogniteClient | null
): ServiceContainer {
	return {
		classifier: {
			getWorkOrderById: (config, id) =>
				getWorkOrderById(getClient(), config, id),
			getWorkOrdersWithAssetFilter: (config, limit, assetClasses) =>
				getWorkOrdersWithAssetFilter(getClient(), config, limit, assetClasses),
			classifyWorkOrder: (config, text, assetClass, agentId) =>
				classifyWorkOrder(getClient(), config, text, assetClass, agentId),
			extractResult: (response, config) =>
				extractClassificationResultWithConfig(response, config),
			updateClassification: (config, workOrderExternalId, newClassification) =>
				updateWorkOrderClassification(
					getClient(),
					config,
					workOrderExternalId,
					newClassification
				),
		},
		agents: {
			getDefaultAgentExternalId: () => getDefaultAgentExternalId(getClient()),
			getDefaultAgentInstructions: () => getDefaultAgentInstructions(),
			getAgentDetails: (externalId) => getAgentDetails(getClient(), externalId),
			listAgents: () => listAgents(getClient()),
			getSupportedModelNames: () => getSupportedModelNames(getClient()),
			getSupportedRuntimeVersions: () =>
				getSupportedRuntimeVersions(getClient()),
			ensureDefaultAgent: () => ensureDefaultAgent(getClient()),
			updateAgent: (externalId, params) =>
				updateAgent(getClient(), externalId, params),
		},
		config: {
			loadFromCdf: () => loadConfigFromCdf(getClient()),
			saveToCdf: (config) => saveConfigToCdf(getClient(), config),
		},
		evalSet: {
			getTestNames: () => getEvalSetTestNames(getClient()),
			getTestNameForWorkOrder: (workOrder) =>
				getTestNameForWorkOrder(workOrder),
			addToEvalSet: (
				config,
				workOrder,
				classificationData,
				classifiedText,
				agentModel,
				agentExternalId
			) =>
				addToEvalSet(
					getClient(),
					config,
					workOrder,
					classificationData,
					classifiedText,
					agentModel,
					agentExternalId
				),
			getYamlContent: () => getEvalSetYamlContent(getClient()),
		},
	};
}
