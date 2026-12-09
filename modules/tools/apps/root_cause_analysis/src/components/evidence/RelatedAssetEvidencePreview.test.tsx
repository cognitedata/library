import type { CogniteClient } from "@cognite/sdk";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { RelatedAssetEvidencePreview } from "@/components/evidence/RelatedAssetEvidencePreview";
import {
	InstanceDetailsContext,
	type InstanceDetailsContextType,
} from "@/hooks/useInstanceDetails";
import {
	getPreviewDisplayPropertiesForView,
	getRelatedAssetView,
} from "@/services/cdfViews";
import type { ResolvedAsset } from "@/types/asset";

function renderWithContext(
	fetchRelatedInstanceDetails: InstanceDetailsContextType["fetchRelatedInstanceDetails"]
) {
	const queryClient = new QueryClient({
		defaultOptions: { queries: { retry: false } },
	});
	const fakeSdk = {} as CogniteClient;
	return render(
		<QueryClientProvider client={queryClient}>
			<InstanceDetailsContext.Provider
				value={{
					useCogniteSdk: () => fakeSdk,
					fetchAssetDetails: vi.fn(),
					fetchInstancePreviewDetails: vi.fn(),
					fetchRelatedInstanceDetails,
				}}
			>
				<RelatedAssetEvidencePreview
					asset={{ space: "sp", externalId: "asset-1", type: "asset" }}
				/>
			</InstanceDetailsContext.Provider>
		</QueryClientProvider>
	);
}

describe(RelatedAssetEvidencePreview.name, () => {
	it("shows loading state while related asset details are being fetched", () => {
		const neverResolves = vi.fn(() => new Promise<ResolvedAsset>(() => {}));
		renderWithContext(neverResolves);

		expect(screen.getByText(/Loading .* details/i)).toBeInTheDocument();
	});

	it("renders error message when fetching related asset details fails", async () => {
		const failingFetch = vi.fn(() =>
			Promise.reject(new Error("Related asset fetch failed"))
		);
		renderWithContext(failingFetch);

		await waitFor(() => {
			expect(
				screen.getByText("Related asset fetch failed")
			).toBeInTheDocument();
		});
	});

	it("renders resolved asset properties when fetch succeeds", async () => {
		const displayProp =
			getPreviewDisplayPropertiesForView(getRelatedAssetView("asset"))?.find(
				(prop) => prop !== "name" && prop !== "description"
			) ?? "objectId";
		const resolved: ResolvedAsset = {
			space: "sp",
			externalId: "asset-1",
			name: "Centrifugal Pump P-101",
			description: "",
			properties: { [displayProp]: "PUMP-101-TAG" },
		};
		const succeedingFetch = vi.fn(() => Promise.resolve(resolved));
		renderWithContext(succeedingFetch);

		await waitFor(() => {
			expect(screen.getByText("PUMP-101-TAG")).toBeInTheDocument();
		});
	});
});
