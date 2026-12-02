/**
 * Service interfaces for dependency injection.
 * CogniteClient is bound at container creation time, not passed per call.
 */

import type {
	ClassificationResult,
	ConfigData,
	RawAgentResponse,
	WorkOrder,
} from "../types";
import type {
	AgentRuntimeInfo,
	AgentSummary,
	AgentUpdateParams,
} from "./agentsService";

export interface IClassifierService {
	getWorkOrderById(
		config: ConfigData,
		workOrderId: string
	): Promise<WorkOrder | null>;
	getWorkOrdersWithAssetFilter(
		config: ConfigData,
		limit: number,
		assetClasses: string[]
	): Promise<WorkOrder[]>;
	classifyWorkOrder(
		config: ConfigData,
		text: string,
		assetClass: string,
		agentId: string
	): Promise<RawAgentResponse>;
	extractResult(
		response: RawAgentResponse,
		config: ConfigData
	): ClassificationResult;
	updateClassification(
		config: ConfigData,
		workOrderExternalId: string,
		newClassification: string
	): Promise<{ success: boolean; error?: string }>;
}

export interface IAgentsService {
	getDefaultAgentExternalId(): string;
	getDefaultAgentInstructions(): string;
	getAgentDetails(externalId: string): Promise<{
		external_id: string;
		name: string;
		description?: string;
		model?: string;
		runtimeVersion?: string;
		instructions?: string;
		tools?: unknown[];
	} | null>;
	listAgents(): Promise<AgentSummary[]>;
	getSupportedModelNames(): Promise<string[]>;
	getSupportedRuntimeVersions(): Promise<AgentRuntimeInfo[]>;
	ensureDefaultAgent(): Promise<{ externalId: string }>;
	updateAgent(externalId: string, params: AgentUpdateParams): Promise<boolean>;
}

export interface IConfigService {
	loadFromCdf(): Promise<ConfigData | null>;
	saveToCdf(config: ConfigData): Promise<string | null>;
}

export interface IEvalSetService {
	getTestNames(): Promise<Set<string>>;
	getTestNameForWorkOrder(workOrder: WorkOrder): string;
	addToEvalSet(
		config: ConfigData,
		workOrder: WorkOrder,
		classificationData: { failure_mode_name: string; reasoning: string },
		classifiedText: string,
		agentModel: string,
		agentExternalId: string
	): Promise<{
		success: boolean;
		message: string;
		test_name?: string;
		total_tests?: number;
	}>;
	getYamlContent(): Promise<string | null>;
}

export interface ServiceContainer {
	classifier: IClassifierService;
	agents: IAgentsService;
	config: IConfigService;
	evalSet: IEvalSetService;
}
