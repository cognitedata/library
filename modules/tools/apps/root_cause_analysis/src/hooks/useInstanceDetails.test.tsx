import type { CogniteClient } from "@cognite/sdk";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderHook, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";

import {
	createMockAppConfig,
	createMockAppConfigWithLimits,
} from "@/__mocks__/app-config";
import { installAppConfig } from "@/app-config/load";
import type { ResolvedAsset } from "@/types/asset";
import {
	InstanceDetailsContext,
	type InstanceDetailsContextType,
	useInstanceDetails,
} from "./useInstanceDetails";

const mockResolved: ResolvedAsset = {
	space: "sp_assets",
	externalId: "pump-1",
	name: "Pump 1",
	description: "",
	properties: {},
};

describe(useInstanceDetails.name, () => {
	let mockDeps: InstanceDetailsContextType;
	let queryClient: QueryClient;
	let wrapper: ComponentType<{ children: ReactNode }>;

	beforeEach(() => {
		queryClient = new QueryClient({
			defaultOptions: { queries: { retry: false } },
		});
		const fakeSdk = {} as CogniteClient;
		mockDeps = {
			useCogniteSdk: vi.fn(() => fakeSdk),
			fetchAssetDetails: vi.fn().mockResolvedValue(mockResolved),
			fetchInstancePreviewDetails: vi.fn().mockResolvedValue(mockResolved),
			fetchRelatedInstanceDetails: vi.fn().mockResolvedValue(mockResolved),
		};
		wrapper = ({ children }) => (
			<QueryClientProvider client={queryClient}>
				<InstanceDetailsContext.Provider value={mockDeps}>
					{children}
				</InstanceDetailsContext.Provider>
			</QueryClientProvider>
		);
	});

	it("fetches asset details for kind 'asset'", async () => {
		const ref = { space: "sp_assets", externalId: "pump-1" };
		const { result } = renderHook(() => useInstanceDetails(ref, "asset"), {
			wrapper,
		});

		await waitFor(() => expect(result.current.isSuccess).toBe(true));
		expect(result.current.data).toEqual(mockResolved);
		expect(mockDeps.fetchAssetDetails).toHaveBeenCalledWith(
			expect.anything(),
			ref
		);
	});

	it("fetches preview details for preview kinds", async () => {
		const ref = { space: "sp_m", externalId: "wo-1" };
		const { result } = renderHook(() => useInstanceDetails(ref, "workOrder"), {
			wrapper,
		});

		await waitFor(() => expect(result.current.isSuccess).toBe(true));
		expect(mockDeps.fetchInstancePreviewDetails).toHaveBeenCalledWith(
			expect.anything(),
			ref,
			"workOrder"
		);
	});

	it("fetches related instance details for kind 'related'", async () => {
		const ref = {
			space: "sp_assets",
			externalId: "eq-1",
			type: "equipment" as const,
		};
		const { result } = renderHook(() => useInstanceDetails(ref, "related"), {
			wrapper,
		});

		await waitFor(() => expect(result.current.isSuccess).toBe(true));
		expect(mockDeps.fetchRelatedInstanceDetails).toHaveBeenCalledWith(
			expect.anything(),
			ref
		);
	});

	it("is disabled when ref is null", () => {
		const { result } = renderHook(() => useInstanceDetails(null, "asset"), {
			wrapper,
		});

		expect(result.current.fetchStatus).toBe("idle");
		expect(mockDeps.fetchAssetDetails).not.toHaveBeenCalled();
	});

	it("uses config.limits.detailsStaleTimeMs for staleTime", async () => {
		installAppConfig(
			createMockAppConfigWithLimits({ detailsStaleTimeMs: 98_765 })
		);
		const ref = { space: "sp_assets", externalId: "pump-1" };

		const { result } = renderHook(() => useInstanceDetails(ref, "asset"), {
			wrapper,
		});

		await waitFor(() => expect(result.current.isSuccess).toBe(true));

		const query = queryClient
			.getQueryCache()
			.findAll({ queryKey: ["instance-details", "asset"] })[0];
		expect(query?.observers[0]?.options.staleTime).toBe(98_765);
	});
});

afterEach(() => {
	installAppConfig(createMockAppConfig());
});
