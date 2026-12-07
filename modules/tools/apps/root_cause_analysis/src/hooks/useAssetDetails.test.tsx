import type { CogniteClient } from "@cognite/sdk";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
	AssetDetailsContext,
	type AssetDetailsContextType,
	useAssetDetails,
} from "./useAssetDetails";

function createWrapper(deps: AssetDetailsContextType) {
	const queryClient = new QueryClient({
		defaultOptions: { queries: { retry: false } },
	});
	const Wrapper: ComponentType<{ children: ReactNode }> = ({ children }) => (
		<QueryClientProvider client={queryClient}>
			<AssetDetailsContext.Provider value={deps}>
				{children}
			</AssetDetailsContext.Provider>
		</QueryClientProvider>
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
	let mockUseCogniteSdk: ReturnType<typeof vi.fn>;
	let mockFetchAssetDetails: ReturnType<typeof vi.fn>;
	let deps: AssetDetailsContextType;

	beforeEach(() => {
		mockUseCogniteSdk = vi.fn(
			() => ({ project: "test-project" }) as CogniteClient
		);
		mockFetchAssetDetails = vi.fn();
		deps = {
			useCogniteSdk:
				mockUseCogniteSdk as AssetDetailsContextType["useCogniteSdk"],
			fetchAssetDetails:
				mockFetchAssetDetails as AssetDetailsContextType["fetchAssetDetails"],
		};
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
				wrapper: createWrapper(deps),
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
		mockUseCogniteSdk.mockReturnValue(undefined);

		render(
			<AssetDetailsProbe
				assetRef={{ space: "cdf_cdm", externalId: "pump-1" }}
			/>,
			{
				wrapper: createWrapper(deps),
			}
		);

		expect(mockFetchAssetDetails).not.toHaveBeenCalled();
		expect(screen.getByTestId("loading").textContent).toBe("false");
	});
});
