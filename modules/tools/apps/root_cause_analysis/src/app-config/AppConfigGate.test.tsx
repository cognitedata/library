import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type { ReactNode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createMockAppConfig } from "@/__mocks__/app-config";
import { AppConfigGate } from "./AppConfigGate";
import { AppConfigLoadError, type AppConfigService } from "./AppConfigService";
import { installAppConfig } from "./load";
import {
	AppConfigLoaderContext,
	type AppConfigLoaderContextType,
} from "./useAppConfigLoaderViewModel";

describe(AppConfigGate.name, () => {
	let service: AppConfigService;
	let queryClient: QueryClient;

	beforeEach(() => {
		service = { load: vi.fn() };
		queryClient = new QueryClient({
			defaultOptions: { queries: { retry: false } },
		});
	});

	afterEach(() => {
		installAppConfig(createMockAppConfig());
	});

	it("hides children while the config loads", () => {
		vi.mocked(service.load).mockReturnValue(new Promise(() => undefined));

		renderGate(<p>Ready</p>);

		expect(screen.getByRole("status")).toBeInTheDocument();
		expect(screen.queryByText("Ready")).not.toBeInTheDocument();
	});

	it("renders children after the config loads", async () => {
		vi.mocked(service.load).mockResolvedValue(createMockAppConfig());

		renderGate(<p>Ready</p>);

		expect(await screen.findByText("Ready")).toBeInTheDocument();
	});

	it.each([
		["schemaMissing", /not set up/i],
		["notFound", /inst_rca_app_config \/ rca_config/],
		["forbidden", /dataModels:read/],
		["invalid", /invalid/i],
		["unsupportedVersion", /not supported/i],
		["network", /could not be loaded/i],
	] as const)("shows the %s setup screen", async (kind, text) => {
		vi.mocked(service.load).mockRejectedValue(
			new AppConfigLoadError(kind, "detail", ["RCAConfig.limits: required"])
		);

		renderGate(<p>Ready</p>);

		expect(await screen.findByRole("alert")).toHaveTextContent(text);
		expect(screen.queryByText("Ready")).not.toBeInTheDocument();
	});

	it("names the space, node, and fix on the notFound screen", async () => {
		vi.mocked(service.load).mockRejectedValue(
			new AppConfigLoadError("notFound", "missing")
		);

		renderGate(<p>Ready</p>);

		const alert = await screen.findByRole("alert");
		expect(alert).toHaveTextContent("inst_rca_app_config / rca_config");
		expect(alert).toHaveTextContent("root_cause_analysis");
	});

	it("lists the validation issues", async () => {
		vi.mocked(service.load).mockRejectedValue(
			new AppConfigLoadError("invalid", "bad", ["RCAConfig.limits: required"])
		);

		renderGate(<p>Ready</p>);

		expect(await screen.findByText("RCAConfig.limits: required")).toBeVisible();
	});

	it("calls the loader again when Retry is pressed", async () => {
		vi.mocked(service.load)
			.mockRejectedValueOnce(new AppConfigLoadError("network", "offline"))
			.mockResolvedValueOnce(createMockAppConfig());

		renderGate(<p>Ready</p>);
		await userEvent.click(await screen.findByRole("button", { name: "Retry" }));

		expect(await screen.findByText("Ready")).toBeInTheDocument();
		expect(service.load).toHaveBeenCalledTimes(2);
	});

	function renderGate(children: ReactNode) {
		const context: AppConfigLoaderContextType = {
			useAppConfigService: () => service,
		};
		return render(
			<QueryClientProvider client={queryClient}>
				<AppConfigLoaderContext.Provider value={context}>
					<AppConfigGate>{children}</AppConfigGate>
				</AppConfigLoaderContext.Provider>
			</QueryClientProvider>
		);
	}
});
