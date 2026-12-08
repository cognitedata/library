import type { HostAppAPI } from "@cognite/app-sdk";
import { renderHook, waitFor } from "@testing-library/react";
import { createElement, type ReactNode } from "react";
import { describe, expect, it, vi } from "vitest";

import { HostAppContext, useHostApp } from "./useHostApp";

function createMockHostApi(): HostAppAPI {
	return {
		getProject: vi.fn(async () => "test-project"),
		getBaseUrl: vi.fn(),
		getAccessToken: vi.fn(),
		getAppId: vi.fn(async () => "root-cause-analysis"),
		syncInternalState: vi.fn(),
		navigateInternal: vi.fn(),
		navigateExternal: vi.fn(),
		registerAgentServer: vi.fn(),
		unregisterAgentServer: vi.fn(),
		sendAgentLayoutMode: vi.fn(),
		sendAgentMessage: vi.fn(),
		sendAgentTheme: vi.fn(),
		setActiveAgent: vi.fn(),
		setHideShell: vi.fn(),
	};
}

describe(useHostApp.name, () => {
	it("resolves the host API from connectToHostApp", async () => {
		const api = createMockHostApi();
		const connectToHostApp = vi.fn().mockResolvedValue({ api });

		const { result } = renderHook(() => useHostApp({ connectToHostApp }));

		await waitFor(() => {
			expect(result.current).toBe(api);
		});
		expect(connectToHostApp).toHaveBeenCalledWith({
			applicationName: "root-cause-analysis",
		});
	});

	it("returns null when the host connection fails", async () => {
		const connectToHostApp = vi
			.fn()
			.mockRejectedValue(new Error("host unavailable"));

		const { result } = renderHook(() => useHostApp({ connectToHostApp }));

		await waitFor(() => {
			expect(result.current).toBeNull();
		});
	});

	it("uses connectToHostApp injected via HostAppContext", async () => {
		const api = createMockHostApi();
		const connectToHostApp = vi.fn().mockResolvedValue({ api });
		const wrapper = ({ children }: { children: ReactNode }) =>
			createElement(
				HostAppContext.Provider,
				{ value: { connectToHostApp } },
				children
			);

		const { result } = renderHook(() => useHostApp(), { wrapper });

		await waitFor(() => {
			expect(result.current).toBe(api);
		});
		expect(connectToHostApp).toHaveBeenCalledWith({
			applicationName: "root-cause-analysis",
		});
	});
});
