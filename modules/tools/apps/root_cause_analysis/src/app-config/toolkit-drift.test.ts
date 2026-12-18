import { describe, expect, it } from "vitest";
import analysisAgentYaml from "../../agents/agent_rca_analysis.Agent.yaml?raw";
import dataRetrievalAgentYaml from "../../agents/agent_rca_data_retrieval.Agent.yaml?raw";
import appJson from "../../app.json";
import schemaYaml from "../../data_modeling/dm_sol_rca_app.Space.yaml?raw";
import instanceYaml from "../../data_modeling/inst_rca_app_config.Space.yaml?raw";
import containerYaml from "../../data_modeling/RCAConfig.Container.yaml?raw";
import viewYaml from "../../data_modeling/RCAConfig.View.yaml?raw";
import modelYaml from "../../data_modeling/RCAConfig_SOL.DataModel.yaml?raw";
import nodeYaml from "../../data_modeling/rca_config.Node.yaml?raw";
import configYaml from "../../default.config.yaml?raw";
import fixture from "../__mocks__/app-config.fixture.json";
import { RCA_CONFIG_LOCATION as LOCATION } from "./config-location";
import { loadAppConfig } from "./load";

/** Node `dataModel.views` key → Toolkit variable prefix (`<prefix>_space`, `_external_id`, `_version`). */
const VIEW_VARIABLE_PREFIXES = {
	asset: "rca_asset_view",
	equipment: "rca_equipment_view",
	file: "rca_file_view",
	fileCategory: "rca_file_category_view",
	timeSeries: "rca_time_series_view",
	notification: "rca_notification_view",
	workOrder: "rca_work_order_view",
	diagramAnnotation: "rca_diagram_annotation_view",
} as const;

type ViewKey = keyof typeof VIEW_VARIABLE_PREFIXES;

/** Views listed in the agent tool `dataModels` (external id only). */
const DATA_RETRIEVAL_TOOL_VIEW_KEYS: readonly ViewKey[] = [
	"asset",
	"file",
	"fileCategory",
	"timeSeries",
	"notification",
	"workOrder",
];
const ANALYSIS_TOOL_VIEW_KEYS: readonly ViewKey[] = [
	"asset",
	"file",
	"timeSeries",
	"notification",
	"workOrder",
];
/** Views the data retrieval instruction examples name (space, external id, and version). */
const DATA_RETRIEVAL_EXAMPLE_VIEW_KEYS: readonly ViewKey[] = [
	"asset",
	"file",
	"timeSeries",
	"notification",
	"workOrder",
];
function variablesIn(text: string): string[] {
	return [...text.matchAll(/\{\{\s*(rca_[a-z0-9_]+)\s*\}\}/g)].map(
		(match) => match[1]
	);
}

function definedVariables(): Set<string> {
	return new Set(
		[...configYaml.matchAll(/^(rca_[a-z0-9_]+):/gm)].map((match) => match[1])
	);
}

function viewVariables(key: ViewKey): string[] {
	const prefix = VIEW_VARIABLE_PREFIXES[key];
	return [`${prefix}_space`, `${prefix}_external_id`, `${prefix}_version`];
}

describe("toolkit config drift", () => {
	it("keeps the fixed identifiers aligned with the toolkit YAML", () => {
		expect(schemaYaml).toContain(`space: ${LOCATION.schemaSpace}`);
		expect(instanceYaml).toContain(`space: ${LOCATION.instanceSpace}`);
		expect(modelYaml).toContain(`externalId: ${LOCATION.dataModelExternalId}`);
		expect(viewYaml).toContain(`externalId: ${LOCATION.viewExternalId}`);
		expect(nodeYaml).toContain(`space: ${LOCATION.instanceSpace}`);
		expect(nodeYaml).toContain(`externalId: ${LOCATION.nodeExternalId}`);
	});

	it("only uses rca_* Toolkit variables inside {{ ... }} on the config node", () => {
		const nonToolkit = [...nodeYaml.matchAll(/\{\{\s*([^}\s]+)\s*\}\}/g)]
			.map((match) => match[1] ?? "")
			.filter((name) => !name.startsWith("rca_"));
		expect(nonToolkit).toEqual([]);
	});

	it("defines every rca_* variable used by the node and agent YAMLs", () => {
		const defined = definedVariables();
		const used = new Set([
			...variablesIn(nodeYaml),
			...variablesIn(analysisAgentYaml),
			...variablesIn(dataRetrievalAgentYaml),
		]);
		const undefinedVariables = [...used].filter((name) => !defined.has(name));
		expect(used.size).toBeGreaterThan(0);
		expect(undefinedVariables).toEqual([]);
	});

	it.each(Object.keys(VIEW_VARIABLE_PREFIXES) as ViewKey[])(
		"node view %s uses its rca_* view variables",
		(key) => {
			for (const variable of viewVariables(key)) {
				expect(variablesIn(nodeYaml)).toContain(variable);
			}
		}
	);

	it.each([
		["data retrieval", dataRetrievalAgentYaml, DATA_RETRIEVAL_TOOL_VIEW_KEYS],
		["analysis", analysisAgentYaml, ANALYSIS_TOOL_VIEW_KEYS],
	] as const)(
		"%s agent YAML tool dataModels use the node view external id variables",
		(_name, yaml, keys) => {
			const used = variablesIn(yaml);
			for (const key of keys) {
				expect(used).toContain(`${VIEW_VARIABLE_PREFIXES[key]}_external_id`);
			}
		}
	);

	it("data retrieval agent examples use the node view variables", () => {
		const used = variablesIn(dataRetrievalAgentYaml);
		for (const key of DATA_RETRIEVAL_EXAMPLE_VIEW_KEYS) {
			for (const variable of viewVariables(key)) {
				expect(used, variable).toContain(variable);
			}
		}
	});
	it.each([
		["data retrieval", dataRetrievalAgentYaml],
		["analysis", analysisAgentYaml],
	] as const)(
		"%s agent YAML tool dataModels use the core and IDM data model variables",
		(_name, yaml) => {
			const used = variablesIn(yaml);
			for (const prefix of ["rca_core_data_model", "rca_idm_data_model"]) {
				for (const suffix of ["space", "external_id", "version"]) {
					expect(used).toContain(`${prefix}_${suffix}`);
				}
			}
		}
	);

	it.each([
		["data retrieval", dataRetrievalAgentYaml],
		["analysis", analysisAgentYaml],
	] as const)(
		"%s agent YAML has no hard-coded data model literals",
		(_name, yaml) => {
			expect(yaml).not.toMatch(
				/cdf_cdm|cdf_idm|CogniteCore|CogniteProcessIndustries/
			);
			expect(yaml).not.toContain("root-cause-analysis://");
		}
	);

	it("takes the agent resource server uri from rca_agent_resource_server_uri", () => {
		expect(variablesIn(analysisAgentYaml)).toContain(
			"rca_agent_resource_server_uri"
		);
		expect(variablesIn(nodeYaml)).toContain("rca_agent_resource_server_uri");
	});

	it("keeps agent ids and data model references out of app.json", () => {
		expect(appJson).not.toHaveProperty("application");
	});

	it("keeps the fixture valid against the schema", () => {
		expect(() => loadAppConfig(structuredClone(fixture))).not.toThrow();
	});

	it.each(["viewMappings", "cluster", "llm", "conventions"] as const)(
		"keeps the %s node literal equal to the fixture",
		(section) => {
			const match = new RegExp(`^\\s+${section}: (\\{.*\\})\\s*$`, "m").exec(
				nodeYaml
			);
			expect(match, section).not.toBeNull();
			expect(JSON.parse(match?.[1] ?? "")).toEqual(
				fixture[section as keyof typeof fixture]
			);
		}
	);

	it.each(Object.keys(fixture.prompts))(
		"keeps the %s prompt template in the node equal to the fixture",
		(key) => {
			const match = new RegExp(`^\\s+${key}: (".*")\\s*$`, "m").exec(nodeYaml);
			expect(match, key).not.toBeNull();
			expect(JSON.parse(match?.[1] ?? "")).toBe(
				fixture.prompts[key as keyof typeof fixture.prompts]
			);
		}
	);

	it.each(Object.keys(VIEW_VARIABLE_PREFIXES) as ViewKey[])(
		"keeps the %s view equal to the default.config.yaml values",
		(key) => {
			const prefix = VIEW_VARIABLE_PREFIXES[key];
			expect(fixture.dataModel.views[key]).toEqual({
				space: defaultOf(`${prefix}_space`),
				externalId: defaultOf(`${prefix}_external_id`),
				version: defaultOf(`${prefix}_version`),
			});
		}
	);

	it("keeps every limit equal to its default.config.yaml value", () => {
		for (const [name, value] of Object.entries(fixture.limits)) {
			const snakeName = name.replace(
				/[A-Z]/g,
				(letter) => `_${letter.toLowerCase()}`
			);
			expect(defaultOf(`rca_limits_${snakeName}`), name).toBe(value);
		}
	});

	it("keeps the agent ids, api versions, and resource uri equal to the defaults", () => {
		expect(fixture.agents).toEqual({
			dataRetrievalExternalId: defaultOf(
				"rca_data_retrieval_agent_external_id"
			),
			rcaAnalysisExternalId: defaultOf("rca_analysis_agent_external_id"),
			resourceServerUri: defaultOf("rca_agent_resource_server_uri"),
			agentsApiVersion: defaultOf("rca_agents_api_version"),
			chatApiVersion: defaultOf("rca_agents_chat_api_version"),
			maxMessagesPerTurn: defaultOf("rca_agents_max_messages_per_turn"),
		});
	});

	it("aligns data retrieval agent sorts with SPEC §5.1", () => {
		expect(dataRetrievalAgentYaml).toMatch(
			/2\. \*\*Files\*\*[\s\S]*?Sort by `externalId` \*\*ascending\*\*/
		);
		expect(dataRetrievalAgentYaml).toMatch(
			/3\. \*\*Time series\*\*[\s\S]*?Sort by `name` ascending, then `externalId` ascending/
		);
		expect(dataRetrievalAgentYaml).toMatch(
			/4\. \*\*Notifications\*\*[\s\S]*?Sort by `sourceCreatedTime` \*\*descending\*\* \(nulls last\), then `externalId` ascending/
		);
		expect(dataRetrievalAgentYaml).toMatch(
			/5\. \*\*Work orders\*\*[\s\S]*?Sort by `sourceCreatedTime` \*\*descending\*\* \(nulls last\), then `externalId` ascending/
		);
		expect(dataRetrievalAgentYaml).not.toContain("startTime");
		expect(dataRetrievalAgentYaml).toContain(
			'"sort": [{"property": ["node", "externalId"], "direction": "ascending"}]'
		);
		expect(dataRetrievalAgentYaml).toContain(
			'"sourceCreatedTime"], "direction": "descending", "nullsFirst": false}, {"property": ["node", "externalId"], "direction": "ascending"}'
		);
	});

	it.each([
		["data retrieval", dataRetrievalAgentYaml],
		["analysis", analysisAgentYaml],
	] as const)("%s agent YAML pins runtimeVersion 1.3.0", (_name, yaml) => {
		expect(yaml).toMatch(/^runtimeVersion:\s*"?1\.3\.0"?\s*$/m);
	});

	it.each([
		["data retrieval", dataRetrievalAgentYaml],
		["analysis", analysisAgentYaml],
	] as const)(
		"%s agent YAML uses literal block scalar for instructions (F21)",
		(_name, yaml) => {
			expect(yaml).toMatch(/^instructions:\s*\|\s*$/m);
		}
	);

	it("marks cluster non-nullable in RCAConfig.Container.yaml to match the schema", () => {
		const clusterBlock =
			/\r?\n {2}cluster:\r?\n[\s\S]*?\r?\n {2}\w/.exec(containerYaml)?.[0] ??
			"";
		expect(clusterBlock).toContain("nullable: false");
		const { cluster: _cluster, ...withoutCluster } = structuredClone(fixture);
		expect(() => loadAppConfig(withoutCluster)).toThrow();
	});
});

function defaultOf(variable: string): string | number {
	const raw = new RegExp(`^${variable}:\\s*(.*?)\\s*$`, "m").exec(
		configYaml
	)?.[1];
	if (raw === undefined) throw new Error(`Missing default for ${variable}`);
	const unquoted = raw.replace(/^"(.*)"$/, "$1");
	return /^\d+$/.test(unquoted) ? Number(unquoted) : unquoted;
}
