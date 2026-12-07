import { afterEach, describe, expect, it, vi } from "vitest";
import {
	createMockAppConfig,
	createMockAppConfigWithLimits,
} from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";

import {
	fetchNotificationByExternalId,
	searchNotificationsByPrefix,
} from "./notificationSearch";

const mockFetchNode = vi.fn();
const mockSearchByExternalId = vi.fn();
const mockSearchByProperty = vi.fn();
const mockDedupe = vi.fn((nodes: unknown[]) => nodes);
const mockMap = vi.fn((node: { externalId: string }) => ({
	space: "cdf_idm",
	externalId: node.externalId,
	title: node.externalId,
	description: node.externalId,
}));

// Module-level service boundary; isolates notification search from CDF instance queries
vi.mock("@/services/cdfInstanceQuery", () => ({
	fetchNodeByExternalId: (...args: unknown[]) => mockFetchNode(...args),
	searchNodesByExternalIdPrefix: (...args: unknown[]) =>
		mockSearchByExternalId(...args),
	searchNodesByViewPropertyPrefix: (...args: unknown[]) =>
		mockSearchByProperty(...args),
	dedupeNodesByRef: (nodes: unknown[]) => mockDedupe(nodes),
}));

// Module-level service boundary; function under test imports mapper directly
vi.mock("@/services/notificationMapper", () => ({
	mapNodeToStartingPointNotification: (node: { externalId: string }) =>
		mockMap(node),
}));

describe(fetchNotificationByExternalId.name, () => {
	it("returns null when node is missing", async () => {
		mockFetchNode.mockResolvedValue(null);
		await expect(
			fetchNotificationByExternalId({} as never, "missing")
		).resolves.toBeNull();
	});

	it("maps found node to starting point notification", async () => {
		mockFetchNode.mockResolvedValue({
			externalId: "n-1",
			instanceType: "node",
		});
		await expect(
			fetchNotificationByExternalId({} as never, "n-1")
		).resolves.toEqual({
			space: "cdf_idm",
			externalId: "n-1",
			title: "n-1",
			description: "n-1",
		});
	});
});

describe(searchNotificationsByPrefix.name, () => {
	it("merges externalId and name searches, dedupes, and limits results", async () => {
		mockSearchByExternalId.mockResolvedValue([
			{ externalId: "b", instanceType: "node" },
			{ externalId: "a", instanceType: "node" },
		]);
		mockSearchByProperty.mockResolvedValue([
			{ externalId: "a", instanceType: "node" },
		]);

		const results = await searchNotificationsByPrefix({} as never, "alarm", 2);

		expect(mockSearchByExternalId).toHaveBeenCalled();
		expect(mockSearchByProperty).toHaveBeenCalled();
		expect(mockDedupe).toHaveBeenCalled();
		expect(results).toHaveLength(2);
	});
});

describe("notificationSearchLimit from the config", () => {
	afterEach(() => installAppConfig(createMockAppConfig()));

	it("uses the configured limit when none is given", async () => {
		installAppConfig(
			createMockAppConfigWithLimits({ notificationSearchLimit: 2 })
		);
		mockSearchByExternalId.mockResolvedValue(
			["a", "b", "c", "d"].map((externalId) => ({
				externalId,
				instanceType: "node",
			}))
		);
		mockSearchByProperty.mockResolvedValue([]);

		const results = await searchNotificationsByPrefix({} as never, "n");

		expect(results).toHaveLength(2);
		expect(mockSearchByExternalId).toHaveBeenLastCalledWith(
			expect.anything(),
			expect.anything(),
			"n",
			2
		);
	});
});
