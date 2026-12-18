import { describe, expect, it } from "vitest";
import rawConfig from "@/__mocks__/app-config.fixture.json";
import { AppConfigError } from "./errors";
import { parseConfigNode } from "./schema";

function issuesFor(raw: unknown): readonly string[] {
	try {
		parseConfigNode(raw);
	} catch (error) {
		if (error instanceof AppConfigError) return error.issues;
		throw error;
	}
	return [];
}

describe(parseConfigNode.name, () => {
	it("parses the fixture", () => {
		const config = parseConfigNode(structuredClone(rawConfig));

		expect(config.dataModel.views.workOrder.externalId).toBe(
			"CogniteMaintenanceOrder"
		);
		expect(config.limits.upsertBatchSize).toBe(1000);
	});

	it("rejects removed limit keys and removed optional views", () => {
		const issues = issuesFor({
			...rawConfig,
			dataModel: {
				views: {
					...rawConfig.dataModel.views,
					incident: { space: "sp", externalId: "Incident", version: "v1" },
				},
			},
			limits: {
				...rawConfig.limits,
				catalogMaxTimeSeries: 120,
				canvasMaxFiles: 80,
				assetPrefixSearchLimit: 10,
			},
		});

		expect(issues).toEqual(
			expect.arrayContaining([
				expect.stringMatching(/^RCAConfig\.dataModel\.views: .*incident/),
				expect.stringMatching(/^RCAConfig\.limits: .*catalogMaxTimeSeries/),
			])
		);
	});

	it("enforces new llm, conventions, and limits constraints", () => {
		const issues = issuesFor({
			...rawConfig,
			llm: {
				canvasLayout: { temperature: 0 },
				timeSeriesSelection: { maxCompletionTokens: 4000, temperature: 0 },
				defaults: { maxCompletionTokens: 20000, temperature: 1 },
			},
			conventions: {
				relatedEntityIdPrefixes: [],
				incidentFileCategoryCodes: [],
				incidentFileCategoryNamePattern: "[invalid-regex",
			},
			limits: {
				...rawConfig.limits,
				canvasListPageSize: 1001,
			},
		});

		expect(issues).toEqual(
			expect.arrayContaining([
				expect.stringMatching(
					/^RCAConfig\.llm\.canvasLayout\.maxCompletionTokens: /
				),
				expect.stringMatching(
					/^RCAConfig\.conventions\.incidentFileCategoryNamePattern: /
				),
				expect.stringMatching(/^RCAConfig\.limits\.canvasListPageSize: /),
			])
		);
	});

	it("ignores unknown top-level properties", () => {
		expect(issuesFor({ ...rawConfig, extra: true })).toEqual([]);
	});

	it("reports every issue at once with its path", () => {
		const { asset: _asset, ...views } = rawConfig.dataModel.views;
		const raw = {
			...rawConfig,
			dataModel: { views },
			agents: { ...rawConfig.agents, unknownKey: "x" },
			limits: {
				...rawConfig.limits,
				upsertBatchSize: 1.5,
				deleteBatchSize: 1001,
				annotationQueryLimit: 10001,
			},
		};

		const issues = issuesFor(raw);

		expect(issues).toEqual(
			expect.arrayContaining([
				expect.stringMatching(/^RCAConfig\.dataModel\.views\.asset: /),
				expect.stringMatching(/^RCAConfig\.agents: .*unknownKey/),
				expect.stringMatching(/^RCAConfig\.limits\.upsertBatchSize: /),
				expect.stringMatching(/^RCAConfig\.limits\.deleteBatchSize: /),
				expect.stringMatching(/^RCAConfig\.limits\.annotationQueryLimit: /),
			])
		);
		expect(issues).toHaveLength(5);
	});

	it("reports an unsupported schema version", () => {
		const issues = issuesFor({ ...rawConfig, schemaVersion: 2 });

		expect(issues).toEqual([
			expect.stringMatching(/^RCAConfig\.schemaVersion: .*unsupported version/),
		]);
	});

	it("reports missing or non-numeric schemaVersion as invalid rather than unsupported version", () => {
		const missingIssues = issuesFor({ ...rawConfig, schemaVersion: undefined });
		expect(missingIssues).toEqual([
			expect.stringMatching(/^RCAConfig\.schemaVersion: /),
		]);
		expect(missingIssues[0]).not.toMatch(/unsupported version/);

		const stringIssues = issuesFor({ ...rawConfig, schemaVersion: "1" });
		expect(stringIssues[0]).not.toMatch(/unsupported version/);
	});

	it("rejects a non-object node", () => {
		expect(issuesFor(null)).toHaveLength(1);
	});

	it("rejects invalid resourceServerUri scheme, hostSuffix without leading dot, and excessive maxMessagesPerTurn", () => {
		const issues = issuesFor({
			...rawConfig,
			agents: {
				...rawConfig.agents,
				resourceServerUri: "bad_uri with space",
				maxMessagesPerTurn: 1_000_000,
			},
			fusion: {
				...rawConfig.fusion,
				hostSuffix: "fusion.cognite.com",
			},
		});

		expect(issues).toEqual(
			expect.arrayContaining([
				expect.stringMatching(/^RCAConfig\.agents\.resourceServerUri: /),
				expect.stringMatching(/^RCAConfig\.agents\.maxMessagesPerTurn: /),
				expect.stringMatching(/^RCAConfig\.fusion\.hostSuffix: /),
			])
		);
	});

	it("requires evidenceMaxFiles, evidenceMaxTimeSeries, and evidenceMaxRelated as positive integers", () => {
		const {
			evidenceMaxFiles: _files,
			evidenceMaxTimeSeries: _ts,
			evidenceMaxRelated: _related,
			...limitsWithoutEvidenceCaps
		} = rawConfig.limits as Record<string, unknown>;

		const missingIssues = issuesFor({
			...rawConfig,
			limits: limitsWithoutEvidenceCaps,
		});

		expect(missingIssues).toEqual(
			expect.arrayContaining([
				expect.stringMatching(/^RCAConfig\.limits\.evidenceMaxFiles: /),
				expect.stringMatching(/^RCAConfig\.limits\.evidenceMaxTimeSeries: /),
				expect.stringMatching(/^RCAConfig\.limits\.evidenceMaxRelated: /),
			])
		);

		const invalidIssues = issuesFor({
			...rawConfig,
			limits: {
				...rawConfig.limits,
				evidenceMaxFiles: 0,
				evidenceMaxTimeSeries: -1,
				evidenceMaxRelated: 1.5,
			},
		});

		expect(invalidIssues).toEqual(
			expect.arrayContaining([
				expect.stringMatching(/^RCAConfig\.limits\.evidenceMaxFiles: /),
				expect.stringMatching(/^RCAConfig\.limits\.evidenceMaxTimeSeries: /),
				expect.stringMatching(/^RCAConfig\.limits\.evidenceMaxRelated: /),
			])
		);
	});

	describe("prompt placeholders", () => {
		const valid = {
			rcaAnalysis:
				"<<assetSpace>> <<assetExternalId>> <<equipmentClassInstruction>> <<sourceReferencing>> <<evidenceSections>> <<problemBlock>>",
			rcaAnalysisEquipmentClassSuggested: "<<classLabel>> <<classKey>>",
			rcaAnalysisEquipmentClassUnknown: "Unknown class.",
			rcaAnalysisSourceReferencing: "<<sourceRefLinkExamples>>",
			evidenceRetrieval:
				"<<assetSpace>> <<assetExternalId>> <<bucketLines>> <<jsonKeys>>",
			canvasLayout: "<<jsonSchema>> <<rcaText>> <<catalogText>>",
			timeSeriesSelection:
				"<<jsonSchema>> <<maxSelections>> <<rcaText>> <<candidateCount>> <<candidatesJson>>",
			canvasLayoutJsonSchema: '{"rcas": []}',
			timeSeriesSelectionJsonSchema: '{"selectedTimeSeries": []}',
			jsonOnlySystem: "JSON only.",
			jsonRetry: "Retry JSON.",
			navigateCauseMapToolDescription: "Navigate cause map.",
			askAtlasContextPrefix: "prefix",
			askAtlasContextSuffix: "suffix",
			askAtlasSeedMessage: "seed",
		};

		it("accepts templates with required and optional placeholders", () => {
			expect(issuesFor({ ...rawConfig, prompts: valid })).toEqual([]);
		});

		it("requires the prompts section", () => {
			const { prompts: _prompts, ...withoutPrompts } = rawConfig;

			expect(issuesFor(withoutPrompts)).toEqual([
				expect.stringMatching(/^RCAConfig\.prompts: /),
			]);
		});

		it("reports a missing required placeholder", () => {
			const issues = issuesFor({
				...rawConfig,
				prompts: { ...valid, canvasLayout: "<<jsonSchema>> <<rcaText>>" },
			});

			expect(issues).toEqual([
				expect.stringMatching(
					/^RCAConfig\.prompts\.canvasLayout: .*<<catalogText>>/
				),
			]);
		});

		it("reports an unknown placeholder", () => {
			const issues = issuesFor({
				...rawConfig,
				prompts: { ...valid, askAtlasSeedMessage: "seed <<nope>>" },
			});

			expect(issues).toEqual([
				expect.stringMatching(
					/^RCAConfig\.prompts\.askAtlasSeedMessage: .*<<nope>>/
				),
			]);
		});

		it("reports malformed placeholders containing spaces or punctuation", () => {
			const issues = issuesFor({
				...rawConfig,
				prompts: { ...valid, askAtlasSeedMessage: "seed << bad-token >>" },
			});

			expect(issues).toEqual([
				expect.stringMatching(
					/^RCAConfig\.prompts\.askAtlasSeedMessage: .*<< bad-token >>/
				),
			]);
		});
	});
});
