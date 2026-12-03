/**
 * Shared test helpers for hook tests that need ServiceProvider + ConfigContext.
 */

import { vi } from "vitest";
import type {
	IAgentsService,
	IClassifierService,
	IConfigService,
	IEvalSetService,
	ServiceContainer,
} from "../../services/interfaces";
import type { WorkOrder } from "../../types";

function createMockClassifier(): IClassifierService {
	return {
		getWorkOrderById: vi.fn(),
		getWorkOrdersWithAssetFilter: vi.fn(),
		classifyWorkOrder: vi.fn(),
		extractResult: vi.fn(),
		updateClassification: vi.fn(),
	};
}

export function createMockAgents(): IAgentsService {
	return {
		getDefaultAgentExternalId: vi.fn().mockReturnValue("test_agent_id"),
		getDefaultAgentInstructions: vi.fn().mockReturnValue(""),
		getAgentDetails: vi.fn().mockResolvedValue(null),
		listAgents: vi.fn().mockResolvedValue([]),
		getSupportedModelNames: vi.fn().mockResolvedValue([]),
		getSupportedRuntimeVersions: vi.fn().mockResolvedValue([]),
		ensureDefaultAgent: vi
			.fn()
			.mockResolvedValue({ externalId: "test_agent_id" }),
		updateAgent: vi.fn().mockResolvedValue(true),
	};
}

function createMockConfigService(): IConfigService {
	return {
		loadFromCdf: vi.fn(),
		saveToCdf: vi.fn(),
	};
}

function createMockEvalSet(): IEvalSetService {
	return {
		getTestNames: vi.fn().mockResolvedValue(new Set<string>()),
		getTestNameForWorkOrder: vi.fn(
			(wo: WorkOrder) => `work_order_${wo.externalId ?? "unknown"}`
		),
		addToEvalSet: vi.fn(),
		getYamlContent: vi.fn(),
	};
}

export function createMockContainer(
	overrides?: Partial<ServiceContainer>
): ServiceContainer {
	return {
		classifier: overrides?.classifier ?? createMockClassifier(),
		agents: overrides?.agents ?? createMockAgents(),
		config: overrides?.config ?? createMockConfigService(),
		evalSet: overrides?.evalSet ?? createMockEvalSet(),
	};
}
