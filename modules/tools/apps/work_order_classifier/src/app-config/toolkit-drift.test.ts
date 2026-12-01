import { load } from "js-yaml";
import { describe, expect, it } from "vitest";
import schemaYaml from "../../data_modeling/dm_sol_woc_app.Space.yaml?raw";
import instanceYaml from "../../data_modeling/inst_woc_app_config.Space.yaml?raw";
import viewYaml from "../../data_modeling/WOCConfig.View.yaml?raw";
import modelYaml from "../../data_modeling/WOCConfig_SOL.DataModel.yaml?raw";
import nodeYaml from "../../data_modeling/woc_config.Node.yaml?raw";
import defaultsYaml from "../../default.config.yaml?raw";
import shipped from "../testing/shippedAppConfig.json";
import {
	CONFIG_DATA_MODEL,
	CONFIG_INSTANCE_SPACE,
	CONFIG_NODE_EXTERNAL_ID,
	CONFIG_SCHEMA_SPACE,
	CONFIG_VIEW,
} from "./config-location";

describe("toolkit config drift", () => {
	it("keeps the fixed identifiers aligned with the toolkit YAML", () => {
		expect(schemaYaml).toContain(`space: ${CONFIG_SCHEMA_SPACE}`);
		expect(instanceYaml).toContain(`space: ${CONFIG_INSTANCE_SPACE}`);
		expect(modelYaml).toContain(`externalId: ${CONFIG_DATA_MODEL}`);
		expect(viewYaml).toContain(`externalId: ${CONFIG_VIEW}`);
		expect(nodeYaml).toContain(`space: ${CONFIG_INSTANCE_SPACE}`);
		expect(nodeYaml).toContain(`externalId: ${CONFIG_NODE_EXTERNAL_ID}`);
	});

	it("ships a cdf_project default for the agent external id", () => {
		expect(defaultsYaml).toContain("cdf_project:");
	});
});

interface SampleAssetClass {
	name: string;
}

interface SampleFailureMode {
	relevant_asset_classes: string[];
}

interface SampleConfigBlock {
	asset_classes: SampleAssetClass[];
	failure_modes: SampleFailureMode[];
	work_order_classification_field: string | null;
}

/** Parses the `sampleConfig` block of the node YAML without resolving Toolkit variables. */
function readNodeSampleConfig(): SampleConfigBlock {
	const start = nodeYaml.indexOf("sampleConfig:");
	const end = nodeYaml.indexOf("sampleWorkOrders:");
	const parsed = load(nodeYaml.slice(start, end)) as {
		sampleConfig: SampleConfigBlock;
	};
	return parsed.sampleConfig;
}

describe("numeric limits in the node", () => {
	it("passes Toolkit limit variables unquoted so they deploy as numbers", () => {
		expect(nodeYaml).not.toMatch(/["']\{\{\s*woc_limits_/);
		expect(nodeYaml).toMatch(/lookupLimit: \{\{ woc_limits_lookup \}\}/);
	});
});

describe("shipped sample config", () => {
	it("matches the test fixture", () => {
		expect(readNodeSampleConfig()).toEqual(shipped.sampleConfig);
	});

	it("gives every sample asset class at least one failure mode", () => {
		const { asset_classes, failure_modes } = readNodeSampleConfig();
		const uncovered = asset_classes
			.map((assetClass) => assetClass.name)
			.filter(
				(name) =>
					!failure_modes.some((mode) =>
						mode.relevant_asset_classes.includes(name)
					)
			);
		expect(uncovered).toEqual([]);
	});

	it("contains no customer identifiers and leaves the classification field empty", () => {
		expect(nodeYaml).not.toMatch(/valhall|celanese/i);
		expect(readNodeSampleConfig().work_order_classification_field).toBe("");
	});
});
