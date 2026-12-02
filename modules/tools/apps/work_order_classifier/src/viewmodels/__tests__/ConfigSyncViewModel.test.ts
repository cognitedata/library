import { beforeEach, describe, expect, it, vi } from "vitest";
import type { IConfigService } from "../../services/interfaces";
import type { ConfigData } from "../../types";
import { DEFAULT_CONFIG } from "../../types";
import { ConfigSyncViewModel } from "../ConfigSyncViewModel";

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

function createMocks() {
	const configService: IConfigService = {
		loadFromCdf: vi.fn(),
		saveToCdf: vi.fn(),
	};
	let config = { ...TEST_CONFIG };
	const setConfig = vi.fn((c: ConfigData) => {
		config = c;
	});
	const getConfig = () => config;
	return { configService, getConfig, setConfig };
}

describe("ConfigSyncViewModel", () => {
	let mocks: ReturnType<typeof createMocks>;
	let vm: ConfigSyncViewModel;

	beforeEach(() => {
		mocks = createMocks();
		vm = new ConfigSyncViewModel(
			mocks.configService,
			mocks.getConfig,
			mocks.setConfig
		);
	});

	it("has correct initial state", () => {
		expect(vm.getSnapshot()).toEqual({
			cdfSyncStatus: "idle",
			cdfSyncMessage: "",
		});
	});

	it("syncToCdf sets success on save", async () => {
		vi.mocked(mocks.configService.saveToCdf).mockResolvedValue("ok");

		await vm.syncToCdf();

		expect(vm.getSnapshot().cdfSyncStatus).toBe("success");
		expect(vm.getSnapshot().cdfSyncMessage).toBe(
			"Configuration saved to Cognite."
		);
		expect(mocks.configService.saveToCdf).toHaveBeenCalledWith(
			expect.objectContaining({
				model_space: "my_space",
				last_updated: expect.any(String),
			})
		);
		expect(mocks.setConfig).toHaveBeenCalledWith(
			expect.objectContaining({ last_updated: expect.any(String) })
		);
	});

	it("syncToCdf sets error on failure", async () => {
		vi.mocked(mocks.configService.saveToCdf).mockRejectedValue(
			new Error("Upload failed")
		);

		await vm.syncToCdf();

		expect(vm.getSnapshot().cdfSyncStatus).toBe("error");
		expect(vm.getSnapshot().cdfSyncMessage).toBe("Upload failed");
	});

	it("loadFromCdf sets success when config found", async () => {
		const loadedConfig: ConfigData = {
			...DEFAULT_CONFIG,
			model_space: "loaded_space",
			last_updated: "2025-01-01T00:00:00Z",
		};
		vi.mocked(mocks.configService.loadFromCdf).mockResolvedValue(loadedConfig);

		await vm.loadFromCdf();

		expect(vm.getSnapshot().cdfSyncStatus).toBe("success");
		expect(vm.getSnapshot().cdfSyncMessage).toBe(
			"Configuration loaded from Cognite."
		);
		expect(mocks.setConfig).toHaveBeenCalledWith(loadedConfig);
	});

	it("loadFromCdf sets error when no config found", async () => {
		vi.mocked(mocks.configService.loadFromCdf).mockResolvedValue(null);

		await vm.loadFromCdf();

		expect(vm.getSnapshot().cdfSyncStatus).toBe("error");
		expect(vm.getSnapshot().cdfSyncMessage).toBe(
			"No saved configuration found in Cognite."
		);
	});

	it("loadFromCdf sets error on failure", async () => {
		vi.mocked(mocks.configService.loadFromCdf).mockRejectedValue(
			new Error("Download failed")
		);

		await vm.loadFromCdf();

		expect(vm.getSnapshot().cdfSyncStatus).toBe("error");
		expect(vm.getSnapshot().cdfSyncMessage).toBe("Download failed");
	});

	it("resetConfig loads from CDF then falls back to provided config", async () => {
		vi.mocked(mocks.configService.loadFromCdf).mockResolvedValue(null);
		const fallback = { ...DEFAULT_CONFIG, model_space: "fallback" };

		await vm.resetConfig(fallback);

		expect(mocks.setConfig).toHaveBeenCalledWith(fallback);
	});

	it("resetConfig sets an error and keeps the config when CDF load rejects", async () => {
		vi.mocked(mocks.configService.loadFromCdf).mockRejectedValue(
			new Error("503: unavailable")
		);

		await vm.resetConfig({ ...DEFAULT_CONFIG, model_space: "fallback" });

		expect(mocks.setConfig).not.toHaveBeenCalled();
		expect(vm.getSnapshot().cdfSyncStatus).toBe("error");
		expect(vm.getSnapshot().cdfSyncMessage).toBe("503: unavailable");
	});

	it("resetConfig uses CDF config when available", async () => {
		const cdfConfig = { ...DEFAULT_CONFIG, model_space: "from_cdf" };
		vi.mocked(mocks.configService.loadFromCdf).mockResolvedValue(cdfConfig);

		await vm.resetConfig({ ...DEFAULT_CONFIG });

		expect(mocks.setConfig).toHaveBeenCalledWith(cdfConfig);
	});

	it("notifies listeners on state change", async () => {
		const listener = vi.fn();
		vm.subscribe(listener);

		vi.mocked(mocks.configService.saveToCdf).mockResolvedValue("ok");
		await vm.syncToCdf();

		// loading + success = 2 notifications
		expect(listener.mock.calls.length).toBeGreaterThanOrEqual(2);
	});
});
