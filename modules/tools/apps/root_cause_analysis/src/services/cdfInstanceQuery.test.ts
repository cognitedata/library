import { afterEach, describe, expect, it, vi } from "vitest";
import { createMockAppConfigWithLimits } from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import {
	dedupeNodesByRef,
	readViewNodeProperties,
	retrieveNodes,
	searchNodesByExternalIdPrefix,
	searchNodesByViewPropertyPrefix,
} from "./cdfInstanceQuery";
import { getInstanceKindView } from "./cdfViews";
import { getViewPropertyKey } from "./views";

vi.spyOn(cdfTaskRunner, "schedule").mockImplementation((fn) => fn());

const notificationViewKey = getViewPropertyKey(
	getInstanceKindView("notification")
);

function listNode(overrides: {
	externalId: string;
	space?: string;
	properties?: Record<string, unknown>;
}) {
	return {
		externalId: overrides.externalId,
		space: overrides.space ?? getInstanceKindView("notification").space,
		instanceType: "node" as const,
		properties: {
			[getInstanceKindView("notification").space]: {
				[notificationViewKey]: overrides.properties ?? {},
			},
		},
	};
}

describe(dedupeNodesByRef.name, () => {
	it("keeps first occurrence per space:externalId", () => {
		const nodes = [
			listNode({ externalId: "a", properties: { name: "first" } }),
			listNode({ externalId: "a", properties: { name: "second" } }),
			listNode({ externalId: "b" }),
		];

		expect(dedupeNodesByRef(nodes)).toHaveLength(2);
		expect(
			readViewNodeProperties(
				dedupeNodesByRef(nodes)[0],
				getInstanceKindView("notification")
			).name
		).toBe("first");
	});
});

describe(searchNodesByExternalIdPrefix.name, () => {
	it("queries instances.search with externalId prefix filter", async () => {
		const search = vi
			.fn()
			.mockResolvedValue({ items: [listNode({ externalId: "NOTIF-1" })] });
		const client = { instances: { search } };

		const results = await searchNodesByExternalIdPrefix(
			client as never,
			getInstanceKindView("notification"),
			"NOTIF",
			5
		);

		expect(results).toHaveLength(1);
		expect(search).toHaveBeenCalledWith({
			view: {
				type: "view",
				space: getInstanceKindView("notification").space,
				externalId: getInstanceKindView("notification").externalId,
				version: getInstanceKindView("notification").version,
			},
			instanceType: "node",
			filter: { prefix: { property: ["node", "externalId"], value: "NOTIF" } },
			limit: 5,
		});
		expect(search.mock.calls[0]?.[0]?.view).not.toHaveProperty("instanceKind");
		expect(search.mock.calls[0]?.[0]?.view).not.toHaveProperty("intake");
		expect(search.mock.calls[0]?.[0]?.view).not.toHaveProperty("canvas");
	});
});

describe(searchNodesByViewPropertyPrefix.name, () => {
	it("queries instances.search with view property prefix filter", async () => {
		const search = vi.fn().mockResolvedValue({ items: [] });
		const client = { instances: { search } };

		await searchNodesByViewPropertyPrefix(
			client as never,
			getInstanceKindView("notification"),
			"name",
			"Pump",
			10
		);

		expect(search).toHaveBeenCalledWith(
			expect.objectContaining({
				view: {
					type: "view",
					space: getInstanceKindView("notification").space,
					externalId: getInstanceKindView("notification").externalId,
					version: getInstanceKindView("notification").version,
				},
				instanceType: "node",
				filter: {
					prefix: {
						property: [
							getInstanceKindView("notification").space,
							notificationViewKey,
							"name",
						],
						value: "Pump",
					},
				},
				limit: 10,
			})
		);
	});
});

describe(retrieveNodes.name, () => {
	afterEach(() => {
		installAppConfig(createMockAppConfigWithLimits({}));
	});

	it("chunks by instanceRetrieveBatchSize, schedules through cdfTaskRunner, and returns nodes in input order", async () => {
		installAppConfig(
			createMockAppConfigWithLimits({ instanceRetrieveBatchSize: 2 })
		);
		const scheduleSpy = vi.spyOn(cdfTaskRunner, "schedule");
		scheduleSpy.mockClear();

		const retrieve = vi
			.fn()
			.mockResolvedValueOnce({
				items: [
					listNode({ externalId: "n-2", space: "s1" }),
					listNode({ externalId: "n-1", space: "s1" }),
				],
			})
			.mockResolvedValueOnce({
				items: [listNode({ externalId: "n-3", space: "s1" })],
			});
		const client = { instances: { retrieve } };
		const sources = [{ source: getInstanceKindView("notification") }];
		const refs = [
			{ space: "s1", externalId: "n-1" },
			{ space: "s1", externalId: "n-2" },
			{ space: "s1", externalId: "n-3" },
		];

		const result = await retrieveNodes(client as never, sources, refs);

		expect(retrieve).toHaveBeenCalledTimes(2);
		expect(scheduleSpy).toHaveBeenCalledTimes(2);
		expect(result.map((n) => n.externalId)).toEqual(["n-1", "n-2", "n-3"]);
	});
});
