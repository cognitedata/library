import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import { NavigationProvider } from "@/contexts/NavigationProvider";
import { useInstanceDetails } from "@/hooks/useInstanceDetails";
import { useNavigation } from "@/hooks/useNavigation";
import { EquipmentOverview } from "@/pages/EquipmentOverview";
import { createMockNavigation } from "@/test/createMockNavigation";
import { mockQueryResult } from "@/test/mockQueryResult";
import type { ResolvedAsset } from "@/types/asset";

import "@/test/mockStreamingText";

// Isolates page unit test from real CDF asset details network calls
vi.mock("@/hooks/useInstanceDetails");
// Provides controllable navigation state for page unit test
vi.mock("@/hooks/useNavigation");
// Provides controllable investigation session key for page unit test
const mockUseAssetDetails = vi.mocked(useInstanceDetails);
const mockUseNavigation = vi.mocked(useNavigation);
const BASE_ASSET = {
	space: "cdf_cdm",
	externalId: "pump-001",
	name: "Feed Pump",
	description: "Centrifugal pump",
};

function mockAsset(
	overrides: Partial<{
		data: ResolvedAsset | undefined;
		isLoading: boolean;
		error: Error | null;
		refetch: ReturnType<typeof useInstanceDetails>["refetch"];
		isFetching: boolean;
	}> = {}
) {
	const {
		data,
		isLoading = false,
		error = null,
		refetch,
		isFetching = false,
	} = overrides;
	const assetData =
		"data" in overrides
			? data
			: {
					...BASE_ASSET,
					properties: {},
				};
	mockUseAssetDetails.mockReturnValue(
		mockQueryResult(assetData as ResolvedAsset, {
			status: error ? "error" : isLoading ? "pending" : "success",
			isLoading,
			error,
			isFetching,
			...(refetch ? { refetch } : {}),
		})
	);
}

function renderPage() {
	const queryClient = new QueryClient({
		defaultOptions: { queries: { retry: false } },
	});

	return render(
		<QueryClientProvider client={queryClient}>
			<NavigationProvider>
				<EquipmentOverview />
			</NavigationProvider>
		</QueryClientProvider>
	);
}

describe("EquipmentOverview", () => {
	it("prompts to return home when no investigation is active", () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: null,
				selectedAsset: null,
				problemDescription: "",
				currentPage: "equipment-overview",
			})
		);
		mockAsset({ data: undefined });

		renderPage();

		expect(screen.getByText(/no active investigation/i)).toBeInTheDocument();
	});

	it("renders full-width starting point chips without repeating the page title", async () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				startingPoint: {
					asset: BASE_ASSET,
					problemDescription: "High vibration",
				},
				selectedAsset: BASE_ASSET,
				problemDescription: "High vibration",
				currentPage: "equipment-overview",
				activeSessionKey: "cdf_cdm:pump-001|id:abc",
			})
		);
		mockAsset({
			data: {
				...BASE_ASSET,
				properties: { equipClass: "Pump", tag: "P-101" },
			},
		});

		renderPage();

		expect(
			screen.queryByRole("heading", { name: "Equipment overview" })
		).not.toBeInTheDocument();
		expect(screen.getByText("ISO 14224 equipment class")).toBeInTheDocument();
		expect(screen.getByText("Common failure modes")).toBeInTheDocument();
		expect(
			await screen.findByRole("button", { name: "Start data retrieval" })
		).toBeInTheDocument();
		expect(
			screen.queryByRole("heading", { name: "Starting point" })
		).not.toBeInTheDocument();
		expect(
			screen.getByRole("button", { name: "Edit starting point" })
		).toBeInTheDocument();
		expect(screen.getByText("Feed Pump")).toBeInTheDocument();
		expect(screen.getByText("pump-001")).toBeInTheDocument();
		expect(
			screen.getByText("Feed Pump").closest(".flex.w-full")
		).toBeInTheDocument();
		expect(screen.getByText(/High vibration/)).toBeInTheDocument();
		expect(screen.getByText("Problem description")).toBeInTheDocument();
		expect(screen.getByText("tag")).toBeInTheDocument();
		expect(screen.getByTestId("equipment-overview-scroll-region")).toHaveClass(
			"overflow-y-auto"
		);
	});

	it("shows notification chip when starting point includes a notification", () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				startingPoint: {
					asset: BASE_ASSET,
					problemDescription: "High vibration",
					notification: {
						space: "ops",
						externalId: "notif-001",
						title: "Vibration alarm",
						description: "Exceeded threshold",
					},
				},
				selectedAsset: BASE_ASSET,
				problemDescription: "High vibration",
				currentPage: "equipment-overview",
				activeSessionKey: "cdf_cdm:pump-001|id:abc",
			})
		);
		mockAsset();

		renderPage();

		expect(screen.getByText("Vibration alarm")).toBeInTheDocument();
		expect(screen.getByText("notif-001")).toBeInTheDocument();
		expect(screen.getByText(/High vibration/)).toBeInTheDocument();
		expect(screen.getByText("Problem description")).toBeInTheDocument();
	});

	it("prompts to return to intake when no asset is selected", async () => {
		const navigate = vi.fn();
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				selectedAsset: null,
				problemDescription: "",
				currentPage: "equipment-overview",
				navigate,
			})
		);
		mockAsset({ data: undefined });

		renderPage();

		expect(screen.getByText(/no asset selected/i)).toBeInTheDocument();
		await userEvent.click(
			screen.getByRole("button", { name: /back to intake/i })
		);
		expect(navigate).toHaveBeenCalledWith("incident");
	});

	it("shows loading state while asset details are fetched", () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				selectedAsset: BASE_ASSET,
				problemDescription: "Leak",
				currentPage: "equipment-overview",
			})
		);
		mockAsset({ data: undefined, isLoading: true });

		renderPage();
		expect(screen.getByText(/loading asset details/i)).toBeInTheDocument();
	});

	it("shows error state with retry for asset details", async () => {
		const user = userEvent.setup();
		const refetch = vi.fn();

		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				selectedAsset: BASE_ASSET,
				problemDescription: "Leak",
				currentPage: "equipment-overview",
			})
		);
		mockAsset({
			data: undefined,
			error: new Error("CDF unavailable"),
			refetch,
		});

		renderPage();

		expect(
			screen.getByText(/could not load asset details/i)
		).toBeInTheDocument();
		await user.click(screen.getByRole("button", { name: /retry/i }));
		expect(refetch).toHaveBeenCalled();
	});

	it("navigates to data retrieval when continue is clicked", async () => {
		const beginDataRetrieval = vi.fn();

		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				selectedAsset: BASE_ASSET,
				problemDescription: "Leak",
				currentPage: "equipment-overview",
				beginDataRetrieval,
				activeSessionKey: "cdf_cdm:pump-001|id:abc",
			})
		);
		mockAsset();

		renderPage();

		await userEvent.click(
			await screen.findByRole("button", { name: "Start data retrieval" })
		);
		expect(beginDataRetrieval).toHaveBeenCalledWith("run-fresh");
	});

	it("renders a level-1 heading and stacks the action bar below the small breakpoint", async () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeFlow: "investigation",
				selectedAsset: BASE_ASSET,
				problemDescription: "Leak",
				currentPage: "equipment-overview",
				activeSessionKey: "cdf_cdm:pump-001|id:abc",
			})
		);
		mockAsset();

		renderPage();

		expect(screen.getByRole("heading", { level: 1 })).toBeInTheDocument();
		const actionButton = await screen.findByRole("button", {
			name: "Start data retrieval",
		});
		const actionBar = actionButton.closest(".flex-col");
		expect(actionBar).not.toBeNull();
		expect(actionBar).toHaveClass("sm:flex-row");
	});
});
