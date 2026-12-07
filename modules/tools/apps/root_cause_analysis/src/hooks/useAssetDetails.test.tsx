import { useCogniteSdk } from "@cognite/app-sdk/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { fetchAssetDetails } from "@/services/fetchAssetDetails";
import { useAssetDetails } from "./useAssetDetails";

// Isolates hook unit test from real CDF asset details network calls
vi.mock("@/services/fetchAssetDetails", () => ({
	fetchAssetDetails: vi.fn(),
}));

const mockUseCogniteSdk = vi.mocked(useCogniteSdk);
const mockFetchAssetDetails = vi.mocked(fetchAssetDetails);

function createWrapper() {
	const queryClient = new QueryClient({
		defaultOptions: { queries: { retry: false } },
	});
	const Wrapper: ComponentType<{ children: ReactNode }> = ({ children }) => (
		<QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
	);
	return Wrapper;
}

function AssetDetailsProbe({
	assetRef,
}: {
	assetRef: { space: string; externalId: string } | null;
}) {
	const query = useAssetDetails(assetRef);
	return (
		<div>
			<span data-testid="loading">{String(query.isLoading)}</span>
			<span data-testid="name">{query.data?.name ?? ""}</span>
			<span data-testid="error">{query.error?.message ?? ""}</span>
		</div>
	);
}

describe(useAssetDetails.name, () => {
	beforeEach(() => {
		mockUseCogniteSdk.mockReturnValue({ project: "test-project" } as never);
		mockFetchAssetDetails.mockReset();
	});

	it("loads asset details when sdk and ref are available", async () => {
		mockFetchAssetDetails.mockResolvedValue({
			space: "cdf_cdm",
			externalId: "pump-1",
			name: "Feed Pump",
			description: "Centrifugal pump",
			properties: { equipClass: "Pump" },
		});

		render(
			<AssetDetailsProbe
				assetRef={{ space: "cdf_cdm", externalId: "pump-1" }}
			/>,
			{
				wrapper: createWrapper(),
			}
		);

		await waitFor(() => {
			expect(screen.getByTestId("name").textContent).toBe("Feed Pump");
		});
		expect(mockFetchAssetDetails).toHaveBeenCalledWith(
			{ project: "test-project" },
			{ space: "cdf_cdm", externalId: "pump-1" }
		);
	});

	it("does not fetch when sdk is missing", () => {
		mockUseCogniteSdk.mockReturnValue(undefined as never);

		render(
			<AssetDetailsProbe
				assetRef={{ space: "cdf_cdm", externalId: "pump-1" }}
			/>,
			{
				wrapper: createWrapper(),
			}
		);

		expect(mockFetchAssetDetails).not.toHaveBeenCalled();
		expect(screen.getByTestId("loading").textContent).toBe("false");
	});
});
