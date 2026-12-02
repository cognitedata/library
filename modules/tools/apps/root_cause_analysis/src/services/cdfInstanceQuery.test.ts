import { describe, expect, it, vi } from "vitest";
import { cdfTaskRunner } from "@/shared/utils/semaphore";
import {
	dedupeNodesByRef,
	fetchNodeByExternalId,
	readViewNodeProperties,
	searchNodesByExternalIdPrefix,
	searchNodesByViewPropertyPrefix,
} from "./cdfInstanceQuery";
import { getNotificationView } from "./cdfViews";
import { getViewPropertyKey } from "./views";

vi.spyOn(cdfTaskRunner, "schedule").mockImplementation((fn) => fn());

const notificationViewKey = getViewPropertyKey(getNotificationView());

function listNode(overrides: {
	externalId: string;
	space?: string;
	properties?: Record<string, unknown>;
}) {
	return {
		externalId: overrides.externalId,
		space: overrides.space ?? getNotificationView().space,
		instanceType: "node" as const,
		properties: {
			[getNotificationView().space]: {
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
			readViewNodeProperties(dedupeNodesByRef(nodes)[0], getNotificationView())
				.name
		).toBe("first");
	});
});

describe(searchNodesByExternalIdPrefix.name, () => {
	it("queries instances.list with externalId prefix filter", async () => {
		const list = vi
			.fn()
			.mockResolvedValue({ items: [listNode({ externalId: "NOTIF-1" })] });
		const client = { instances: { list } };

		const results = await searchNodesByExternalIdPrefix(
			client as never,
			getNotificationView(),
			"NOTIF",
			5
		);

		expect(results).toHaveLength(1);
		expect(list).toHaveBeenCalledWith({
			instanceType: "node",
			sources: [
				{
					source: {
						type: "view",
						space: getNotificationView().space,
						externalId: getNotificationView().externalId,
						version: getNotificationView().version,
					},
				},
			],
			filter: { prefix: { property: ["node", "externalId"], value: "NOTIF" } },
			limit: 5,
		});
		expect(list.mock.calls[0]?.[0]?.sources?.[0]?.source).not.toHaveProperty(
			"instanceKind"
		);
		expect(list.mock.calls[0]?.[0]?.sources?.[0]?.source).not.toHaveProperty(
			"intake"
		);
		expect(list.mock.calls[0]?.[0]?.sources?.[0]?.source).not.toHaveProperty(
			"canvas"
		);
	});
});

describe(searchNodesByViewPropertyPrefix.name, () => {
	it("queries instances.list with view property prefix filter", async () => {
		const list = vi.fn().mockResolvedValue({ items: [] });
		const client = { instances: { list } };

		await searchNodesByViewPropertyPrefix(
			client as never,
			getNotificationView(),
			"name",
			"Pump",
			10
		);

		expect(list).toHaveBeenCalledWith(
			expect.objectContaining({
				filter: {
					prefix: {
						property: [
							getNotificationView().space,
							notificationViewKey,
							"name",
						],
						value: "Pump",
					},
				},
			})
		);
	});
});

describe(fetchNodeByExternalId.name, () => {
	it("returns null when list is empty", async () => {
		const client = {
			instances: { list: vi.fn().mockResolvedValue({ items: [] }) },
		};
		await expect(
			fetchNodeByExternalId(client as never, getNotificationView(), "missing")
		).resolves.toBeNull();
	});
});
