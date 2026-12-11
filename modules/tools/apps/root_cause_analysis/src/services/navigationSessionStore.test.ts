import { afterEach, describe, expect, it, vi } from "vitest";

import {
	buildNavigationSessionStorageKey,
	clearNavigationSnapshot,
	createNavigationSnapshot,
	loadNavigationSnapshot,
	NAVIGATION_SESSION_SCHEMA_VERSION,
	parseNavigationSnapshot,
	saveNavigationSnapshot,
} from "@/services/navigationSessionStore";

const startingPoint = {
	asset: { space: "sp", externalId: "pump-001", name: "Pump A" },
	problemDescription: "High vibration",
};

const baseState = {
	currentPage: "data-retrieval" as const,
	activeFlow: "investigation" as const,
	startingPoint,
};

function snapshot(overrides: Record<string, unknown> = {}): string {
	return JSON.stringify({
		schemaVersion: NAVIGATION_SESSION_SCHEMA_VERSION,
		savedAt: "2026-01-01T00:00:00.000Z",
		currentPage: "data-retrieval",
		activeFlow: "investigation",
		startingPoint,
		...overrides,
	});
}

describe("navigationSessionStore", () => {
	afterEach(() => {
		vi.unstubAllGlobals();
		sessionStorage.clear();
	});

	it("buildNavigationSessionStorageKey requires project", () => {
		expect(buildNavigationSessionStorageKey()).toBeNull();
		expect(buildNavigationSessionStorageKey("my-proj")).toBe(
			"rca-template-nav-session-my-proj"
		);
		expect(
			buildNavigationSessionStorageKey("my-proj", "my-app", "user@example.com")
		).toBe("rca-template-nav-session-my-proj-my-app-user@example.com");
	});

	it("round-trips snapshot through sessionStorage", () => {
		const key = "rca-template-nav-session-test";
		const created = createNavigationSnapshot(baseState);
		saveNavigationSnapshot(key, created);

		const loaded = loadNavigationSnapshot(key);
		expect(loaded).toEqual(created);
	});

	it("clearNavigationSnapshot removes stored data", () => {
		const key = "rca-template-nav-session-test";
		saveNavigationSnapshot(key, createNavigationSnapshot(baseState));
		clearNavigationSnapshot(key);
		expect(loadNavigationSnapshot(key)).toBeNull();
	});

	it("uses schema version 2", () => {
		expect(createNavigationSnapshot(baseState).schemaVersion).toBe(
			NAVIGATION_SESSION_SCHEMA_VERSION
		);
	});

	it("accepts a snapshot without a starting point", () => {
		const parsed = parseNavigationSnapshot(
			snapshot({ startingPoint: null, activeFlow: null })
		);

		expect(parsed).toMatchObject({
			startingPoint: null,
			activeFlow: null,
			currentPage: "data-retrieval",
		});
	});

	it("accepts a starting point with a complete notification", () => {
		const notification = {
			space: "sp",
			externalId: "n1",
			title: "Trip",
			description: "Pump tripped",
		};

		const parsed = parseNavigationSnapshot(
			snapshot({ startingPoint: { ...startingPoint, notification } })
		);

		expect(parsed?.startingPoint?.notification).toEqual(notification);
	});

	it.each([
		["not json", "{"],
		["not an object", JSON.stringify([1])],
		["no savedAt", snapshot({ savedAt: 5 })],
		["unknown page", snapshot({ currentPage: "nowhere" })],
		["page not a string", snapshot({ currentPage: 3 })],
		["unknown flow", snapshot({ activeFlow: "other" })],
		[
			"old schema version",
			snapshot({ schemaVersion: NAVIGATION_SESSION_SCHEMA_VERSION - 1 }),
		],
		["invalid schema version", snapshot({ schemaVersion: 99 })],
		["starting point not an object", snapshot({ startingPoint: "pump" })],
		[
			"asset without a name",
			snapshot({
				startingPoint: {
					...startingPoint,
					asset: { space: "sp", externalId: "p" },
				},
			}),
		],
		[
			"asset not an object",
			snapshot({ startingPoint: { ...startingPoint, asset: "p" } }),
		],
		[
			"problem description missing",
			snapshot({ startingPoint: { asset: startingPoint.asset } }),
		],
		[
			"notification missing fields",
			snapshot({
				startingPoint: {
					...startingPoint,
					notification: { space: "sp", externalId: "n1" },
				},
			}),
		],
		[
			"notification not an object",
			snapshot({ startingPoint: { ...startingPoint, notification: "n1" } }),
		],
	])("rejects a snapshot with %s", (_label, raw) => {
		expect(parseNavigationSnapshot(raw)).toBeNull();
	});

	it("removes an unreadable stored snapshot when loading", () => {
		sessionStorage.setItem("key", "{");

		expect(loadNavigationSnapshot("key")).toBeNull();
		expect(sessionStorage.getItem("key")).toBeNull();
		expect(loadNavigationSnapshot("missing")).toBeNull();
	});

	it("does nothing without sessionStorage", () => {
		vi.stubGlobal("sessionStorage", undefined);

		expect(loadNavigationSnapshot("key")).toBeNull();
		expect(() =>
			saveNavigationSnapshot(
				"key",
				createNavigationSnapshot({
					currentPage: "landing",
					activeFlow: null,
					startingPoint: null,
				})
			)
		).not.toThrow();
		expect(() => clearNavigationSnapshot("key")).not.toThrow();
	});

	it("survives a sessionStorage that throws", () => {
		const failing = {
			getItem: () => {
				throw new Error("blocked");
			},
			setItem: () => {
				throw new Error("full");
			},
			removeItem: () => {
				throw new Error("blocked");
			},
		};
		vi.stubGlobal("sessionStorage", failing);

		expect(loadNavigationSnapshot("key")).toBeNull();
		expect(() =>
			saveNavigationSnapshot(
				"key",
				createNavigationSnapshot({
					currentPage: "landing",
					activeFlow: null,
					startingPoint: null,
				})
			)
		).not.toThrow();
		expect(() => clearNavigationSnapshot("key")).not.toThrow();
	});
});
