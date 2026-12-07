import { act, renderHook } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

// useNavigationSessionPersistence reads the active CDF project from useCogniteSdk.
vi.mock("@cognite/app-sdk/react", () => ({
	useCogniteSdk: vi.fn(),
}));

import { useCogniteSdk } from "@cognite/app-sdk/react";
import { useNavigationSessionPersistence } from "@/hooks/useNavigationSessionPersistence";
import {
	buildNavigationSessionStorageKey,
	createNavigationSnapshot,
	loadNavigationSnapshot,
	type NavigationPersistedState,
	saveNavigationSnapshot,
} from "@/services/navigationSessionStore";
import appJson from "../../app.json";

const DEFAULT_STATE: NavigationPersistedState = {
	currentPage: "equipment-overview",
	activeFlow: "investigation",
	startingPoint: {
		asset: { space: "sp_assets", externalId: "pump-101", name: "Pump 101" },
		problemDescription: "High vibration",
	},
};

function mockProject(project: string | undefined): void {
	const mockSdk = project
		? ({ project } as ReturnType<typeof useCogniteSdk>)
		: undefined;
	vi.mocked(useCogniteSdk).mockReturnValue(
		mockSdk as ReturnType<typeof useCogniteSdk>
	);
}

describe("useNavigationSessionPersistence", () => {
	const appExternalId = (appJson as { externalId?: string }).externalId;

	beforeEach(() => {
		vi.clearAllMocks();
		sessionStorage.clear();
		mockProject("test-project");
	});

	afterEach(() => {
		vi.useRealTimers();
	});

	it("returns null storageKey and skips persistence when sdk has no project", () => {
		vi.useFakeTimers();
		mockProject(undefined);
		const applySnapshot = vi.fn();

		const { result } = renderHook(() =>
			useNavigationSessionPersistence({
				state: DEFAULT_STATE,
				applySnapshot,
			})
		);

		vi.advanceTimersByTime(500);

		expect(result.current.storageKey).toBeNull();
		expect(applySnapshot).not.toHaveBeenCalled();
		expect(sessionStorage.length).toBe(0);
	});

	it("debounces saving navigation state to sessionStorage by 300ms", () => {
		vi.useFakeTimers();
		const applySnapshot = vi.fn();
		const expectedKey = buildNavigationSessionStorageKey(
			"test-project",
			appExternalId
		);
		expect(expectedKey).not.toBeNull();

		const { rerender } = renderHook(
			({ state }) =>
				useNavigationSessionPersistence({
					state,
					applySnapshot,
				}),
			{ initialProps: { state: DEFAULT_STATE } }
		);

		vi.advanceTimersByTime(200);
		expect(loadNavigationSnapshot(expectedKey ?? "")).toBeNull();

		const updatedState: NavigationPersistedState = {
			...DEFAULT_STATE,
			currentPage: "data-retrieval",
		};
		rerender({ state: updatedState });

		vi.advanceTimersByTime(200);
		expect(loadNavigationSnapshot(expectedKey ?? "")).toBeNull();

		vi.advanceTimersByTime(100);
		const saved = loadNavigationSnapshot(expectedKey ?? "");
		expect(saved?.currentPage).toBe("data-retrieval");
		expect(saved?.activeFlow).toBe("investigation");
	});

	it("restores an existing snapshot on mount and invokes onSessionRestored", async () => {
		const storageKey = buildNavigationSessionStorageKey(
			"test-project",
			appExternalId
		);
		expect(storageKey).not.toBeNull();
		const persisted = createNavigationSnapshot(DEFAULT_STATE);
		saveNavigationSnapshot(storageKey ?? "", persisted);

		const applySnapshot = vi.fn();
		const onSessionRestored = vi.fn();

		renderHook(() =>
			useNavigationSessionPersistence({
				state: {
					currentPage: "landing",
					activeFlow: null,
					startingPoint: null,
				},
				applySnapshot,
				onSessionRestored,
			})
		);

		await act(async () => {
			await Promise.resolve();
		});

		expect(applySnapshot).toHaveBeenCalledTimes(1);
		expect(applySnapshot).toHaveBeenCalledWith(persisted);
		expect(onSessionRestored).toHaveBeenCalledTimes(1);
	});

	it("clears the persisted snapshot when clearSession is called", () => {
		const storageKey = buildNavigationSessionStorageKey(
			"test-project",
			appExternalId
		);
		expect(storageKey).not.toBeNull();
		saveNavigationSnapshot(
			storageKey ?? "",
			createNavigationSnapshot(DEFAULT_STATE)
		);

		const { result } = renderHook(() =>
			useNavigationSessionPersistence({
				state: DEFAULT_STATE,
				applySnapshot: vi.fn(),
			})
		);

		act(() => {
			result.current.clearSession();
		});

		expect(loadNavigationSnapshot(storageKey ?? "")).toBeNull();
	});
});
