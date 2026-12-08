/**
 * Tests for createServiceContainer – verifies that each method delegates
 * to the underlying service function with the correct client injection.
 */

import type { CogniteClient } from "@cognite/sdk";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { mockClient as mockCogniteClient } from "../testing/mockFactories";
import type { ConfigData, RawAgentResponse, WorkOrder } from "../types";
import { DEFAULT_CONFIG } from "../types";

// ---- Module mocks ----
// These spies assert the factory forwards to each service function. ServiceProvider would hide that wiring.

// Service double so the factory test isolates wiring from CDF calls.
vi.mock("./agentsService", () => ({
	getDefaultAgentExternalId: vi.fn().mockReturnValue("default_agent"),
	getDefaultAgentInstructions: vi.fn().mockReturnValue("instructions"),
	getAgentDetails: vi
		.fn()
		.mockResolvedValue({ external_id: "a1", name: "Agent" }),
	listAgents: vi.fn().mockResolvedValue([]),
	getSupportedModelNames: vi.fn().mockResolvedValue(["azure/gpt-4o"]),
	getSupportedRuntimeVersions: vi.fn().mockResolvedValue([]),
	ensureDefaultAgent: vi
		.fn()
		.mockResolvedValue({ externalId: "default_agent" }),
	updateAgent: vi.fn().mockResolvedValue(true),
}));

// Service double so the test controls CDF responses.
vi.mock("./classifierService", () => ({
	getWorkOrderById: vi
		.fn()
		.mockResolvedValue({ externalId: "wo-1", name: "WO" }),
	getWorkOrdersWithAssetFilter: vi.fn().mockResolvedValue([]),
	classifyWorkOrder: vi.fn().mockResolvedValue({ text: "{}" }),
	extractClassificationResultWithConfig: vi
		.fn()
		.mockReturnValue({ failure_mode_name: "FM" }),
	updateWorkOrderClassification: vi.fn().mockResolvedValue({ success: true }),
}));

// Service double so the test controls CDF responses.
vi.mock("./configService", () => ({
	loadConfigFromCdf: vi.fn().mockResolvedValue(null),
	saveConfigToCdf: vi.fn().mockResolvedValue("ok"),
}));

// Service double so the test controls CDF responses.
vi.mock("./evalSetService", () => ({
	getEvalSetTestNames: vi.fn().mockResolvedValue(new Set(["t1"])),
	getTestNameForWorkOrder: vi.fn().mockReturnValue("work_order_WO-1"),
	addToEvalSet: vi.fn().mockResolvedValue({ success: true, message: "Added" }),
	getEvalSetYamlContent: vi.fn().mockResolvedValue("yaml content"),
}));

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
import { createServiceContainer } from "./createServiceContainer";
import {
	addToEvalSet,
	getEvalSetTestNames,
	getEvalSetYamlContent,
	getTestNameForWorkOrder,
} from "./evalSetService";

// ---- Setup ----

const mockClient = mockCogniteClient({ project: "test" });
const config: ConfigData = { ...DEFAULT_CONFIG };
const workOrder: WorkOrder = { externalId: "WO-1", name: "Test WO" };

describe("createServiceContainer", () => {
	let getClient: () => CogniteClient | null;

	beforeEach(() => {
		vi.clearAllMocks();
		getClient = () => mockClient;
	});

	it("returns a container with all four service groups", () => {
		const container = createServiceContainer(getClient);
		expect(container.classifier).toBeDefined();
		expect(container.agents).toBeDefined();
		expect(container.config).toBeDefined();
		expect(container.evalSet).toBeDefined();
	});

	// ---- classifier ----

	it("classifier.getWorkOrderById delegates with injected client", async () => {
		const container = createServiceContainer(getClient);
		await container.classifier.getWorkOrderById(config, "wo-1");
		expect(getWorkOrderById).toHaveBeenCalledWith(mockClient, config, "wo-1");
	});

	it("classifier.getWorkOrdersWithAssetFilter delegates with injected client", async () => {
		const container = createServiceContainer(getClient);
		await container.classifier.getWorkOrdersWithAssetFilter(config, 10, [
			"Pump",
		]);
		expect(getWorkOrdersWithAssetFilter).toHaveBeenCalledWith(
			mockClient,
			config,
			10,
			["Pump"]
		);
	});

	it("classifier.classifyWorkOrder delegates with injected client", async () => {
		const container = createServiceContainer(getClient);
		await container.classifier.classifyWorkOrder(
			config,
			"text",
			"Pump",
			"agent1"
		);
		expect(classifyWorkOrder).toHaveBeenCalledWith(
			mockClient,
			config,
			"text",
			"Pump",
			"agent1"
		);
	});

	it("classifier.extractResult delegates without client", () => {
		const container = createServiceContainer(getClient);
		const response: RawAgentResponse = { text: "{}" };
		container.classifier.extractResult(response, config);
		expect(extractClassificationResultWithConfig).toHaveBeenCalledWith(
			response,
			config
		);
	});

	it("classifier.updateClassification delegates with injected client", async () => {
		const container = createServiceContainer(getClient);
		await container.classifier.updateClassification(config, "WO-1", "fm1");
		expect(updateWorkOrderClassification).toHaveBeenCalledWith(
			mockClient,
			config,
			"WO-1",
			"fm1"
		);
	});

	// ---- agents ----

	it("agents.getDefaultAgentExternalId delegates with injected client", () => {
		const container = createServiceContainer(getClient);
		const result = container.agents.getDefaultAgentExternalId();
		expect(getDefaultAgentExternalId).toHaveBeenCalledWith(mockClient);
		expect(result).toBe("default_agent");
	});

	it("agents.getAgentDetails delegates with injected client", async () => {
		const container = createServiceContainer(getClient);
		await container.agents.getAgentDetails("a1");
		expect(getAgentDetails).toHaveBeenCalledWith(mockClient, "a1");
	});

	it("agents.getDefaultAgentInstructions delegates without a client", () => {
		const container = createServiceContainer(getClient);
		expect(container.agents.getDefaultAgentInstructions()).toBe("instructions");
		expect(getDefaultAgentInstructions).toHaveBeenCalledWith();
	});

	it("agents.listAgents delegates with injected client", async () => {
		const container = createServiceContainer(getClient);
		await container.agents.listAgents();
		expect(listAgents).toHaveBeenCalledWith(mockClient);
	});

	it("agents.getSupportedModelNames delegates with injected client", async () => {
		const container = createServiceContainer(getClient);
		await container.agents.getSupportedModelNames();
		expect(getSupportedModelNames).toHaveBeenCalledWith(mockClient);
	});

	it("agents.getSupportedRuntimeVersions delegates with injected client", async () => {
		const container = createServiceContainer(getClient);
		await container.agents.getSupportedRuntimeVersions();
		expect(getSupportedRuntimeVersions).toHaveBeenCalledWith(mockClient);
	});

	it("agents.ensureDefaultAgent delegates with injected client", async () => {
		const container = createServiceContainer(getClient);
		await expect(container.agents.ensureDefaultAgent()).resolves.toEqual({
			externalId: "default_agent",
		});
		expect(ensureDefaultAgent).toHaveBeenCalledWith(mockClient);
	});

	it("agents.updateAgent delegates with injected client", async () => {
		const container = createServiceContainer(getClient);
		await container.agents.updateAgent("a1", { model: "azure/gpt-4o" });
		expect(updateAgent).toHaveBeenCalledWith(mockClient, "a1", {
			model: "azure/gpt-4o",
		});
	});

	it("passes a null client into every client-bound method", async () => {
		const container = createServiceContainer(() => null);
		await container.classifier.getWorkOrderById(config, "wo-1");
		await container.classifier.getWorkOrdersWithAssetFilter(config, 5, []);
		await container.classifier.classifyWorkOrder(
			config,
			"text",
			"Pump",
			"agent"
		);
		container.classifier.extractResult({ text: "{}" }, config);
		await container.classifier.updateClassification(config, "WO-1", "fm");
		container.agents.getDefaultAgentExternalId();
		container.agents.getDefaultAgentInstructions();
		await container.agents.getAgentDetails("a1");
		await container.agents.listAgents();
		await container.agents.getSupportedModelNames();
		await container.agents.getSupportedRuntimeVersions();
		await container.agents.ensureDefaultAgent();
		await container.agents.updateAgent("a1", { name: "Renamed" });
		await container.config.loadFromCdf();
		await container.config.saveToCdf(config);
		await container.evalSet.getTestNames();
		container.evalSet.getTestNameForWorkOrder(workOrder);
		await container.evalSet.addToEvalSet(
			config,
			workOrder,
			{ failure_mode_name: "FM", reasoning: "because" },
			"text",
			"model",
			"agent"
		);
		await container.evalSet.getYamlContent();

		expect(getWorkOrderById).toHaveBeenCalledWith(null, config, "wo-1");
		expect(getWorkOrdersWithAssetFilter).toHaveBeenCalledWith(
			null,
			config,
			5,
			[]
		);
		expect(classifyWorkOrder).toHaveBeenCalledWith(
			null,
			config,
			"text",
			"Pump",
			"agent"
		);
		expect(updateWorkOrderClassification).toHaveBeenCalledWith(
			null,
			config,
			"WO-1",
			"fm"
		);
		expect(getDefaultAgentExternalId).toHaveBeenCalledWith(null);
		expect(listAgents).toHaveBeenCalledWith(null);
		expect(getSupportedModelNames).toHaveBeenCalledWith(null);
		expect(getSupportedRuntimeVersions).toHaveBeenCalledWith(null);
		expect(ensureDefaultAgent).toHaveBeenCalledWith(null);
		expect(updateAgent).toHaveBeenCalledWith(null, "a1", { name: "Renamed" });
		expect(loadConfigFromCdf).toHaveBeenCalledWith(null);
		expect(saveConfigToCdf).toHaveBeenCalledWith(null, config);
		expect(getEvalSetTestNames).toHaveBeenCalledWith(null);
		expect(getTestNameForWorkOrder).toHaveBeenCalledWith(workOrder);
		expect(addToEvalSet).toHaveBeenCalledWith(
			null,
			config,
			workOrder,
			{ failure_mode_name: "FM", reasoning: "because" },
			"text",
			"model",
			"agent"
		);
		expect(getEvalSetYamlContent).toHaveBeenCalledWith(null);
	});

	// ---- config ----

	it("config.loadFromCdf delegates with injected client", async () => {
		const container = createServiceContainer(getClient);
		await container.config.loadFromCdf();
		expect(loadConfigFromCdf).toHaveBeenCalledWith(mockClient);
	});

	it("config.saveToCdf delegates with injected client", async () => {
		const container = createServiceContainer(getClient);
		await container.config.saveToCdf(config);
		expect(saveConfigToCdf).toHaveBeenCalledWith(mockClient, config);
	});

	// ---- evalSet ----

	it("evalSet.getTestNames delegates with injected client", async () => {
		const container = createServiceContainer(getClient);
		await container.evalSet.getTestNames();
		expect(getEvalSetTestNames).toHaveBeenCalledWith(mockClient);
	});

	it("evalSet.getTestNameForWorkOrder delegates without client", () => {
		const container = createServiceContainer(getClient);
		container.evalSet.getTestNameForWorkOrder(workOrder);
		expect(getTestNameForWorkOrder).toHaveBeenCalledWith(workOrder);
	});

	it("evalSet.addToEvalSet delegates with injected client", async () => {
		const container = createServiceContainer(getClient);
		const classData = { failure_mode_name: "FM", reasoning: "test" };
		await container.evalSet.addToEvalSet(
			config,
			workOrder,
			classData,
			"text",
			"model",
			"agent"
		);
		expect(addToEvalSet).toHaveBeenCalledWith(
			mockClient,
			config,
			workOrder,
			classData,
			"text",
			"model",
			"agent"
		);
	});

	it("evalSet.getYamlContent delegates with injected client", async () => {
		const container = createServiceContainer(getClient);
		await container.evalSet.getYamlContent();
		expect(getEvalSetYamlContent).toHaveBeenCalledWith(mockClient);
	});

	// ---- getClient getter behavior ----

	it("reads latest client on each call (not stale)", async () => {
		let client: CogniteClient | null = null;
		const container = createServiceContainer(() => client);

		// First call with null client
		await container.config.loadFromCdf();
		expect(loadConfigFromCdf).toHaveBeenCalledWith(null);

		// Update client reference
		client = mockClient;
		await container.config.loadFromCdf();
		expect(loadConfigFromCdf).toHaveBeenCalledWith(mockClient);
	});
});
