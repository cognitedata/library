import type { CogniteClient } from "@cognite/sdk";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import {
	RelatedInstanceDetailsContext,
	type RelatedInstanceDetailsContextType,
	useRelatedInstanceDetails,
} from "./useRelatedInstanceDetails";

function createWrapper(deps: RelatedInstanceDetailsContextType) {
	const queryClient = new QueryClient({
		defaultOptions: { queries: { retry: false } },
	});
	const Wrapper: ComponentType<{ children: ReactNode }> = ({ children }) => (
		<QueryClientProvider client={queryClient}>
			<RelatedInstanceDetailsContext.Provider value={deps}>
				{children}
			</RelatedInstanceDetailsContext.Provider>
		</QueryClientProvider>
	);
	return Wrapper;
}

function RelatedInstanceProbe({
	instanceRef,
}: {
	instanceRef: {
		space: string;
		externalId: string;
		type: "asset" | "equipment";
	} | null;
}) {
	const query = useRelatedInstanceDetails(instanceRef);
	return (
		<div>
			<span data-testid="loading">{String(query.isLoading)}</span>
			<span data-testid="name">{query.data?.name ?? ""}</span>
			<span data-testid="error">{query.error?.message ?? ""}</span>
		</div>
	);
}

describe(useRelatedInstanceDetails.name, () => {
	let mockUseCogniteSdk: ReturnType<typeof vi.fn>;
	let mockFetchRelatedInstanceDetails: ReturnType<typeof vi.fn>;
	let deps: RelatedInstanceDetailsContextType;

	beforeEach(() => {
		mockUseCogniteSdk = vi.fn(
			() => ({ project: "test-project" }) as CogniteClient
		);
		mockFetchRelatedInstanceDetails = vi.fn();
		deps = {
			useCogniteSdk:
				mockUseCogniteSdk as RelatedInstanceDetailsContextType["useCogniteSdk"],
			fetchRelatedInstanceDetails:
				mockFetchRelatedInstanceDetails as RelatedInstanceDetailsContextType["fetchRelatedInstanceDetails"],
		};
	});

	it("loads related instance details when sdk and ref are available", async () => {
		mockFetchRelatedInstanceDetails.mockResolvedValue({
			space: "cdf_cdm",
			externalId: "asset-1",
			name: "Feed line",
			description: "Upstream asset",
			properties: { equipClass: "Line" },
		});

		render(
			<RelatedInstanceProbe
				instanceRef={{ space: "cdf_cdm", externalId: "asset-1", type: "asset" }}
			/>,
			{ wrapper: createWrapper(deps) }
		);

		await waitFor(() => {
			expect(screen.getByTestId("name").textContent).toBe("Feed line");
		});
		expect(mockFetchRelatedInstanceDetails).toHaveBeenCalledWith(
			{ project: "test-project" },
			{ space: "cdf_cdm", externalId: "asset-1", type: "asset" }
		);
	});

	it("does not fetch when sdk is missing", () => {
		mockUseCogniteSdk.mockReturnValue(undefined);

		render(
			<RelatedInstanceProbe
				instanceRef={{ space: "cdf_cdm", externalId: "asset-1", type: "asset" }}
			/>,
			{ wrapper: createWrapper(deps) }
		);

		expect(mockFetchRelatedInstanceDetails).not.toHaveBeenCalled();
		expect(screen.getByTestId("loading").textContent).toBe("false");
	});
});
