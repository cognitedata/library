import { describe, expect, it, vi } from "vitest";

import { createMockAppConfig } from "@/__mocks__/app-config";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";

import {
	ensureRcaSolutionTag,
	getRcaSolutionTag,
	getSolutionTagView,
	rcaSolutionTagInstanceRef,
	readSolutionTagsFromRootProperties,
} from "./canvas-solution-tags";

describe(rcaSolutionTagInstanceRef.name, () => {
	it("returns the stable RCA tag ref", () => {
		expect(rcaSolutionTagInstanceRef()).toEqual({
			externalId: "rca-troubleshooting-rca",
			space: "SolutionTagsInstanceSpace",
		});
	});
});

describe(getRcaSolutionTag.name, () => {
	it("follows the solution tag of the given config", () => {
		const config = createMockAppConfig({
			solutionTag: {
				view: { space: "my_shared", externalId: "MyTag", version: "v3" },
				instanceSpace: "my_tags",
				externalId: "my-tag",
				name: "My RCA",
			},
		});

		expect(getRcaSolutionTag(config)).toEqual({
			instanceSpace: "my_tags",
			externalId: "my-tag",
			name: "My RCA",
		});
		expect(getSolutionTagView(config)).toEqual({
			type: "view",
			space: "my_shared",
			externalId: "MyTag",
			version: "v3",
		});
		expect(rcaSolutionTagInstanceRef(config)).toEqual({
			externalId: "my-tag",
			space: "my_tags",
		});
	});
});

describe(ensureRcaSolutionTag.name, () => {
	it("upserts the CogniteSolutionTag node with display name RCA", async () => {
		const mockUpsert = vi.fn().mockResolvedValue({});
		const client = createMockCogniteClient({
			instances: { upsert: mockUpsert },
		});

		await ensureRcaSolutionTag(client);

		expect(mockUpsert).toHaveBeenCalledOnce();
		const { items } = mockUpsert.mock.calls[0][0] as {
			items: Array<{
				space: string;
				externalId: string;
				sources: Array<{
					source: { externalId: string; space: string; version: string };
					properties: { name: string };
				}>;
			}>;
		};
		expect(items[0]?.space).toBe(getRcaSolutionTag().instanceSpace);
		expect(items[0]?.externalId).toBe(getRcaSolutionTag().externalId);
		expect(items[0]?.sources[0]?.source).toEqual({
			type: "view",
			space: getSolutionTagView().space,
			externalId: getSolutionTagView().externalId,
			version: getSolutionTagView().version,
		});
		expect(items[0]?.sources[0]?.properties).toEqual({ name: "RCA" });
	});
});

describe(readSolutionTagsFromRootProperties.name, () => {
	it("parses solutionTags refs from canvas root properties", () => {
		expect(
			readSolutionTagsFromRootProperties({
				solutionTags: [
					{
						space: "SolutionTagsInstanceSpace",
						externalId: "rca-troubleshooting-rca",
					},
				],
			})
		).toEqual([
			{
				space: "SolutionTagsInstanceSpace",
				externalId: "rca-troubleshooting-rca",
			},
		]);
	});

	it("returns undefined when solutionTags is missing or empty", () => {
		expect(readSolutionTagsFromRootProperties({})).toBeUndefined();
		expect(
			readSolutionTagsFromRootProperties({ solutionTags: [] })
		).toBeUndefined();
	});

	it("supports snake_case external_id and ignores malformed entries", () => {
		expect(
			readSolutionTagsFromRootProperties({
				solutionTags: [
					null,
					"bad",
					{ space: 123, externalId: "ignored" },
					{ space: "sp", external_id: "snake-tag" },
					{ space: "sp" },
				],
			})
		).toEqual([{ space: "sp", externalId: "snake-tag" }]);
	});
});
