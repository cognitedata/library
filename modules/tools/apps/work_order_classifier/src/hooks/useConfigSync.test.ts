import { act, renderHook } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { ServiceContainer } from "../services/interfaces";
import type { ConfigData } from "../types";
import { DEFAULT_CONFIG } from "../types";
import { createMockContainer } from "./__test-helpers__/createMockContainer";
import { createTestWrapper } from "./__test-helpers__/TestWrapper";

// ---- Mocks ----

const mockSdk = { project: "test-project" } as unknown;

// Host-shell SDK; the app does not provide CogniteClient through ServiceProvider.
vi.mock("@cognite/app-sdk/react", () => ({
	useCogniteSdk: () => mockSdk,
}));

// ConfigContext imports Aura at module scope; these hook tests render through ConfigStateProvider only.
vi.mock("@cognite/aura/components", () => ({
	Alert: () => null,
	AlertTitle: () => null,
	AlertDescription: () => null,
}));

const mockSetConfig = vi.fn();
const TEST_CONFIG: ConfigData = {
	...DEFAULT_CONFIG,
	model_space: "my_space",
	failure_modes: [
		{
			name: "Bearing Failure",
			description: "Bearing worn",
			relevant_asset_classes: ["Pump"],
			externalId: "bearing_failure",
		},
	],
};

const configValue = {
	config: TEST_CONFIG,
	setConfig: mockSetConfig,
	loadFromStorage: vi.fn(),
	saveToStorage: vi.fn(),
	isLoaded: true,
};

import { useConfigSync } from "./useConfigSync";

describe("useConfigSync", () => {
	let container: ServiceContainer;

	beforeEach(() => {
		vi.clearAllMocks();
		container = createMockContainer();
	});

	it("has correct initial state", () => {
		const { result } = renderHook(() => useConfigSync(), {
			wrapper: createTestWrapper(container, configValue),
		});

		expect(result.current.cdfSyncStatus).toBe("idle");
		expect(result.current.cdfSyncMessage).toBe("");
	});

	it("syncToCdf sets loading then success on success", async () => {
		vi.mocked(container.config.saveToCdf).mockResolvedValue(
			"config_external_id"
		);

		const { result } = renderHook(() => useConfigSync(), {
			wrapper: createTestWrapper(container, configValue),
		});

		await act(async () => {
			await result.current.syncToCdf();
		});

		expect(result.current.cdfSyncStatus).toBe("success");
		expect(result.current.cdfSyncMessage).toBe(
			"Configuration saved to Cognite."
		);
		expect(container.config.saveToCdf).toHaveBeenCalledWith(
			expect.objectContaining({
				model_space: "my_space",
				last_updated: expect.any(String),
			})
		);
		expect(mockSetConfig).toHaveBeenCalledWith(
			expect.objectContaining({ last_updated: expect.any(String) })
		);
	});

	it("syncToCdf sets error on save failure", async () => {
		vi.mocked(container.config.saveToCdf).mockRejectedValue(
			new Error("Upload failed")
		);

		const { result } = renderHook(() => useConfigSync(), {
			wrapper: createTestWrapper(container, configValue),
		});

		await act(async () => {
			await result.current.syncToCdf();
		});

		expect(result.current.cdfSyncStatus).toBe("error");
		expect(result.current.cdfSyncMessage).toBe("Upload failed");
	});

	it("loadFromCdf sets loading then success on success", async () => {
		const loadedConfig: ConfigData = {
			...DEFAULT_CONFIG,
			model_space: "loaded_space",
			last_updated: "2025-01-01T00:00:00Z",
		};
		vi.mocked(container.config.loadFromCdf).mockResolvedValue(loadedConfig);

		const { result } = renderHook(() => useConfigSync(), {
			wrapper: createTestWrapper(container, configValue),
		});

		await act(async () => {
			await result.current.loadFromCdf();
		});

		expect(result.current.cdfSyncStatus).toBe("success");
		expect(result.current.cdfSyncMessage).toBe(
			"Configuration loaded from Cognite."
		);
		expect(mockSetConfig).toHaveBeenCalledWith(loadedConfig);
	});

	it("loadFromCdf sets error when no config found", async () => {
		vi.mocked(container.config.loadFromCdf).mockResolvedValue(null);

		const { result } = renderHook(() => useConfigSync(), {
			wrapper: createTestWrapper(container, configValue),
		});

		await act(async () => {
			await result.current.loadFromCdf();
		});

		expect(result.current.cdfSyncStatus).toBe("error");
		expect(result.current.cdfSyncMessage).toBe(
			"No saved configuration found in Cognite."
		);
	});

	it("loadFromCdf sets error on load failure", async () => {
		vi.mocked(container.config.loadFromCdf).mockRejectedValue(
			new Error("Download failed")
		);

		const { result } = renderHook(() => useConfigSync(), {
			wrapper: createTestWrapper(container, configValue),
		});

		await act(async () => {
			await result.current.loadFromCdf();
		});

		expect(result.current.cdfSyncStatus).toBe("error");
		expect(result.current.cdfSyncMessage).toBe("Download failed");
	});
});

describe("useConfigSync with null sdk", () => {
	let container: ServiceContainer;

	beforeEach(() => {
		vi.clearAllMocks();
		container = createMockContainer();
	});

	it("syncToCdf works with present sdk", async () => {
		vi.mocked(container.config.saveToCdf).mockResolvedValue("ok");

		const { result } = renderHook(() => useConfigSync(), {
			wrapper: createTestWrapper(container, configValue),
		});

		await act(async () => {
			await result.current.syncToCdf();
		});

		expect(result.current.cdfSyncStatus).toBe("success");
	});
});
