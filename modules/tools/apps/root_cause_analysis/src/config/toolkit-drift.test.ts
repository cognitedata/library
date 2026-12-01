import { describe, expect, it } from "vitest";

import analysisAgentYaml from "../../agents/agent_rca_analysis.Agent.yaml?raw";
import dataRetrievalAgentYaml from "../../agents/agent_rca_data_retrieval.Agent.yaml?raw";
import appJson from "../../app.json";
import configYaml from "../../default.config.yaml?raw";

const AGENTS = [
	{
		slot: "dataRetrieval",
		prefix: "rca_data_retrieval",
		yaml: dataRetrievalAgentYaml,
	},
	{ slot: "rcaAnalysis", prefix: "rca_analysis", yaml: analysisAgentYaml },
] as const;

function readDefault(variable: string): string | undefined {
	return new RegExp(`^${variable}:\\s*(\\S.*?)\\s*$`, "m").exec(
		configYaml
	)?.[1];
}

describe("toolkit config drift", () => {
	it.each(AGENTS)(
		"$slot agent YAML takes its identity from rca_* variables",
		({ prefix, yaml }) => {
			for (const field of ["external_id", "name", "description", "model"]) {
				const key = field === "external_id" ? "externalId" : field;
				expect(yaml).toMatch(
					new RegExp(
						`^${key}: "\\{\\{ ${prefix}_agent_${field} \\}\\}"\\s*$`,
						"m"
					)
				);
			}
		}
	);

	it.each(AGENTS)(
		"app.json $slot default agent id equals the default.config.yaml value",
		({ slot, prefix }) => {
			const defaults = appJson.application.defaultAgentIds;
			expect(readDefault(`${prefix}_agent_external_id`)).toBe(defaults[slot]);
		}
	);

	it("references every agent YAML from exactly one app.json slot", () => {
		const slotIds = Object.values(appJson.application.defaultAgentIds);
		const yamlIds = AGENTS.map(({ prefix }) =>
			readDefault(`${prefix}_agent_external_id`)
		);
		expect([...slotIds].sort()).toEqual([...yamlIds].sort());
		expect(new Set(slotIds).size).toBe(AGENTS.length);
	});
});
