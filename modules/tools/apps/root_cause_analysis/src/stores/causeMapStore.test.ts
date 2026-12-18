import { beforeEach, describe, expect, it, vi } from "vitest";
import { defined } from "@/test/defined";
import {
	commitCauseMapSnapshot,
	exportCauseMapSnapshots,
	getCauseMapInspectionSnapshot,
	getCauseMapSnapshot,
	pushCauseMapLevel,
	resetCauseMap,
	restoreCauseMapSnapshots,
	subscribeCauseMap,
} from "./causeMapStore";

beforeEach(() => {
	resetCauseMap();
});

describe("getCauseMapSnapshot", () => {
	it("returns initial state with empty levels", () => {
		const state = getCauseMapSnapshot();
		expect(state.levels).toEqual([]);
		expect(state.snapshotVersion).toBeTypeOf("number");
	});
});

describe("subscribeCauseMap", () => {
	it("calls listener when state changes", () => {
		const listener = vi.fn();
		const unsub = subscribeCauseMap(listener);
		pushCauseMapLevel({ name: "L1", evaluations: [], selectedKey: "k1" });
		expect(listener).toHaveBeenCalledTimes(1);
		unsub();
	});

	it("stops calling listener after unsubscribe", () => {
		const listener = vi.fn();
		const unsub = subscribeCauseMap(listener);
		unsub();
		pushCauseMapLevel({ name: "L1", evaluations: [], selectedKey: "k1" });
		expect(listener).not.toHaveBeenCalled();
	});
});

describe("pushCauseMapLevel", () => {
	it("appends a level to state", () => {
		pushCauseMapLevel({ name: "Level 1", evaluations: [], selectedKey: "k1" });
		expect(getCauseMapSnapshot().levels).toHaveLength(1);
		expect(getCauseMapSnapshot().levels[0].name).toBe("Level 1");
	});

	it("appends multiple levels in order", () => {
		pushCauseMapLevel({ name: "L1", evaluations: [], selectedKey: "k1" });
		pushCauseMapLevel({ name: "L2", evaluations: [], selectedKey: "k2" });
		const { levels } = getCauseMapSnapshot();
		expect(levels).toHaveLength(2);
		expect(levels[0].name).toBe("L1");
		expect(levels[1].name).toBe("L2");
	});
});

describe("resetCauseMap", () => {
	it("clears all levels", () => {
		pushCauseMapLevel({ name: "L1", evaluations: [], selectedKey: "k1" });
		resetCauseMap();
		expect(getCauseMapSnapshot().levels).toEqual([]);
	});

	it("notifies listeners on reset", () => {
		const listener = vi.fn();
		const unsub = subscribeCauseMap(listener);
		resetCauseMap();
		expect(listener).toHaveBeenCalledTimes(1);
		unsub();
	});
});

describe("commitCauseMapSnapshot / getCauseMapInspectionSnapshot", () => {
	it("returns null for unknown cache key", () => {
		expect(getCauseMapInspectionSnapshot("nonexistent")).toBeNull();
	});

	it("returns null for undefined cache key", () => {
		expect(getCauseMapInspectionSnapshot(undefined)).toBeNull();
	});

	it("does nothing when levels are empty", () => {
		commitCauseMapSnapshot("empty-key");
		expect(getCauseMapInspectionSnapshot("empty-key")).toBeNull();
	});

	it("stores a snapshot and returns it via getCauseMapInspectionSnapshot", () => {
		const level = {
			name: "Root Cause",
			evaluations: [
				{ key: "k1", label: "Wear", relevant: true, reason: "Evidence" },
			],
			selectedKey: "k1",
		};
		pushCauseMapLevel(level);
		commitCauseMapSnapshot("session-123");

		const snapshot = getCauseMapInspectionSnapshot("session-123");
		expect(snapshot).toHaveLength(1);
		expect(defined(snapshot)[0].name).toBe("Root Cause");
	});

	it("bumps snapshotVersion on commit", () => {
		const before = getCauseMapSnapshot().snapshotVersion;
		pushCauseMapLevel({ name: "L", evaluations: [], selectedKey: "k" });
		commitCauseMapSnapshot("key");
		expect(getCauseMapSnapshot().snapshotVersion).toBe(before + 1);
	});

	it("snapshot is a deep clone of levels at commit time", () => {
		const level = { name: "L1", evaluations: [], selectedKey: "k1" };
		pushCauseMapLevel(level);
		commitCauseMapSnapshot("clone-test");
		// Push another level — snapshot should not change
		pushCauseMapLevel({ name: "L2", evaluations: [], selectedKey: "k2" });
		const snapshot = getCauseMapInspectionSnapshot("clone-test");
		expect(snapshot).toHaveLength(1);
	});

	it("clears a previously committed snapshot when a subsequent run commits no levels", () => {
		pushCauseMapLevel({ name: "L1", evaluations: [], selectedKey: "k1" });
		commitCauseMapSnapshot("session-clear");
		expect(getCauseMapInspectionSnapshot("session-clear")).toHaveLength(1);

		const versionBefore = getCauseMapSnapshot().snapshotVersion;
		resetCauseMap();
		commitCauseMapSnapshot("session-clear");

		expect(getCauseMapInspectionSnapshot("session-clear")).toBeNull();
		expect(getCauseMapSnapshot().snapshotVersion).toBe(versionBefore + 1);
	});
});

describe("exportCauseMapSnapshots / restoreCauseMapSnapshots", () => {
	it("exports and restores committed snapshots", () => {
		pushCauseMapLevel({ name: "L1", evaluations: [], selectedKey: "k1" });
		commitCauseMapSnapshot("session-a");

		const exported = exportCauseMapSnapshots();
		restoreCauseMapSnapshots({});
		expect(getCauseMapInspectionSnapshot("session-a")).toBeNull();

		restoreCauseMapSnapshots(exported);
		expect(getCauseMapInspectionSnapshot("session-a")).toEqual([
			{ name: "L1", evaluations: [], selectedKey: "k1" },
		]);
	});
});
