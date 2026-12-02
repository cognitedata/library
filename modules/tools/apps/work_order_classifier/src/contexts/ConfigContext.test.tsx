import {
	act,
	render,
	renderHook,
	screen,
	waitFor,
} from "@testing-library/react";
import type { ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

// Aura UI doubles so tests do not load the design system.
vi.mock("@cognite/aura/components", () => ({
	Alert: ({ children }: { children?: ReactNode }) => (
		<div role="alert">{children}</div>
	),
	AlertTitle: ({ children }: { children?: ReactNode }) => <h2>{children}</h2>,
	AlertDescription: ({ children }: { children?: ReactNode }) => (
		<p>{children}</p>
	),
}));

const sdkState = vi.hoisted(() => ({
	sdk: null as { project: string } | null,
}));

// SDK double so tests do not construct CogniteClient.
vi.mock("@cognite/app-sdk/react", () => ({
	useCogniteSdk: () => sdkState.sdk,
}));

// Service double so the test controls CDF config responses.
vi.mock("../services/configService", () => ({
	loadConfigFromCdf: vi.fn().mockResolvedValue(null),
}));

import { loadConfigFromCdf } from "../services/configService";
import { getDefaultConfig } from "../types";
import { ConfigProvider, useConfig } from "./ConfigContext";

function createWrapper() {
	return function Wrapper({ children }: { children: ReactNode }) {
		return <ConfigProvider>{children}</ConfigProvider>;
	};
}

describe("ConfigContext", () => {
	beforeEach(() => {
		localStorage.clear();
		sdkState.sdk = null;
		vi.clearAllMocks();
	});

	it("ConfigProvider renders children", () => {
		const { result } = renderHook(() => useConfig(), {
			wrapper: createWrapper(),
		});

		// If useConfig doesn't throw, the provider rendered successfully
		expect(result.current).toBeDefined();
		expect(result.current.config).toBeDefined();
	});

	it("useConfig returns config and setConfig", () => {
		const { result } = renderHook(() => useConfig(), {
			wrapper: createWrapper(),
		});

		expect(result.current.config).toBeDefined();
		expect(typeof result.current.setConfig).toBe("function");
		expect(typeof result.current.loadFromStorage).toBe("function");
		expect(typeof result.current.saveToStorage).toBe("function");
		expect(result.current.isLoaded).toBeDefined();
	});

	it("useConfig throws when used outside ConfigProvider", () => {
		// renderHook without wrapper should throw
		expect(() => {
			renderHook(() => useConfig());
		}).toThrow("useConfig must be used within ConfigProvider");
	});

	it("loads default config when localStorage has nothing", () => {
		localStorage.clear();

		const { result } = renderHook(() => useConfig(), {
			wrapper: createWrapper(),
		});

		// Should have default config shape (empty asset_classes, empty failure_modes)
		expect(result.current.config.asset_classes).toBeDefined();
		expect(result.current.config.failure_modes).toBeDefined();
		expect(Array.isArray(result.current.config.asset_classes)).toBe(true);
		expect(Array.isArray(result.current.config.failure_modes)).toBe(true);
	});

	it("setConfig updates the config state", () => {
		const { result } = renderHook(() => useConfig(), {
			wrapper: createWrapper(),
		});

		act(() => {
			result.current.setConfig({
				...result.current.config,
				model_space: "updated_space",
				header_color: "#FF0000",
			});
		});

		expect(result.current.config.model_space).toBe("updated_space");
		expect(result.current.config.header_color).toBe("#FF0000");
	});

	it("setConfig persists to localStorage", () => {
		const { result } = renderHook(() => useConfig(), {
			wrapper: createWrapper(),
		});

		act(() => {
			result.current.setConfig({
				...result.current.config,
				model_space: "persisted_space",
			});
		});

		const stored = localStorage.getItem("work_order_classifier_config");
		expect(stored).not.toBeNull();
		const parsed = JSON.parse(stored ?? "");
		expect(parsed.model_space).toBe("persisted_space");
	});

	it("setConfig accepts a function updater", () => {
		const { result } = renderHook(() => useConfig(), {
			wrapper: createWrapper(),
		});

		act(() => {
			result.current.setConfig((prev) => ({
				...prev,
				model_space: "functional_update",
			}));
		});

		expect(result.current.config.model_space).toBe("functional_update");
	});

	it("loads config from localStorage when present", () => {
		const storedConfig = {
			asset_classes: [{ name: "Stored", description: "From storage" }],
			failure_modes: [],
			model_space: "stored_space",
		};
		localStorage.setItem(
			"work_order_classifier_config",
			JSON.stringify(storedConfig)
		);

		const { result } = renderHook(() => useConfig(), {
			wrapper: createWrapper(),
		});

		expect(result.current.config.model_space).toBe("stored_space");
		expect(result.current.config.asset_classes[0].name).toBe("Stored");
	});

	it("saveToStorage persists config and updates state", () => {
		const { result } = renderHook(() => useConfig(), {
			wrapper: createWrapper(),
		});

		act(() => {
			result.current.saveToStorage({
				...result.current.config,
				model_space: "saved_space",
			});
		});

		expect(result.current.config.model_space).toBe("saved_space");
		const stored = localStorage.getItem("work_order_classifier_config");
		expect(JSON.parse(stored ?? "").model_space).toBe("saved_space");
	});

	it("loadFromStorage reloads config from localStorage", () => {
		const { result } = renderHook(() => useConfig(), {
			wrapper: createWrapper(),
		});

		localStorage.setItem(
			"work_order_classifier_config",
			JSON.stringify({ model_space: "reloaded_space" })
		);

		act(() => {
			result.current.loadFromStorage();
		});

		expect(result.current.config.model_space).toBe("reloaded_space");
	});

	it("saves config loaded from CDF", async () => {
		sdkState.sdk = { project: "demo" };
		vi.mocked(loadConfigFromCdf).mockResolvedValueOnce({
			...getDefaultConfig(),
			model_space: "from-cdf",
			asset_classes: [{ name: "Pump", description: "From CDF" }],
		});

		const { result } = renderHook(() => useConfig(), {
			wrapper: createWrapper(),
		});

		await waitFor(() => {
			expect(result.current.config.model_space).toBe("from-cdf");
		});
		expect(result.current.config.asset_classes[0]?.name).toBe("Pump");
		expect(screen.queryByText("Using sample configuration")).toBeNull();
	});

	it("keeps empty defaults and warns when the CDF load fails", async () => {
		sdkState.sdk = { project: "demo" };
		vi.mocked(loadConfigFromCdf).mockRejectedValueOnce(new Error("network"));

		render(
			<ConfigProvider>
				<div>Ready</div>
			</ConfigProvider>
		);

		expect(await screen.findByRole("alert")).toHaveTextContent(
			"Couldn't load saved settings"
		);
		expect(await screen.findByRole("alert")).toHaveTextContent(
			"Couldn't load your saved settings from Cognite. Empty default settings are still in place. The sample configuration was not applied."
		);
		const stored = localStorage.getItem("work_order_classifier_config");
		const parsed = stored ? JSON.parse(stored) : { asset_classes: [] };
		expect(parsed.asset_classes ?? []).not.toEqual(
			expect.arrayContaining([expect.objectContaining({ name: "Pumps" })])
		);
	});

	it.each([
		["failure_modes", { failure_modes: [{ name: "Local mode" }] }],
		["work_order_instance_space", { work_order_instance_space: "my_space" }],
		[
			"work_order_classification_field",
			{ work_order_classification_field: "sourceContext" },
		],
		["model_version", { model_version: "v9" }],
		["work_order_view_external_id", { work_order_view_external_id: "Custom" }],
	])(
		"preserves local %s edits instead of auto-loading from CDF",
		async (_name, stored) => {
			sdkState.sdk = { project: "demo" };
			localStorage.setItem(
				"work_order_classifier_config",
				JSON.stringify(stored)
			);

			renderHook(() => useConfig(), { wrapper: createWrapper() });

			await act(async () => {
				await Promise.resolve();
			});
			expect(loadConfigFromCdf).not.toHaveBeenCalled();
		}
	);

	it("clears the load notice once the user applies settings", async () => {
		sdkState.sdk = { project: "demo" };
		vi.mocked(loadConfigFromCdf).mockRejectedValueOnce(new Error("network"));

		const { result } = renderHook(() => useConfig(), {
			wrapper: createWrapper(),
		});
		expect(await screen.findByRole("alert")).toBeInTheDocument();

		act(() => {
			result.current.setConfig({ ...result.current.config, model_space: "x" });
		});

		expect(screen.queryByRole("alert")).toBeNull();
	});

	it("clears the load notice when saveToStorage is called", async () => {
		sdkState.sdk = { project: "demo" };
		vi.mocked(loadConfigFromCdf).mockRejectedValueOnce(new Error("network"));

		const { result } = renderHook(() => useConfig(), {
			wrapper: createWrapper(),
		});
		expect(await screen.findByRole("alert")).toBeInTheDocument();

		act(() => {
			result.current.saveToStorage({
				...result.current.config,
				model_space: "y",
			});
		});

		expect(screen.queryByRole("alert")).toBeNull();
	});

	it("does not throw when localStorage rejects the write", () => {
		const { result } = renderHook(() => useConfig(), {
			wrapper: createWrapper(),
		});
		const spy = vi
			.spyOn(Storage.prototype, "setItem")
			.mockImplementation(() => {
				throw new DOMException("quota", "QuotaExceededError");
			});

		expect(() =>
			act(() => {
				result.current.setConfig({
					...result.current.config,
					model_space: "q",
				});
			})
		).not.toThrow();
		expect(result.current.config.model_space).toBe("q");
		spy.mockRestore();
	});

	it("persists the sample config when CDF has no saved file", async () => {
		sdkState.sdk = { project: "demo" };
		vi.mocked(loadConfigFromCdf).mockResolvedValueOnce(null);

		const { result } = renderHook(() => useConfig(), {
			wrapper: createWrapper(),
		});

		await waitFor(() => {
			expect(result.current.config.asset_classes[0]?.name).toBe("Pumps");
		});
		const stored = JSON.parse(
			localStorage.getItem("work_order_classifier_config") ?? "{}"
		);
		expect(stored.asset_classes?.[0]?.name).toBe("Pumps");
		expect(screen.queryByText("Using sample configuration")).toBeNull();
	});
});
