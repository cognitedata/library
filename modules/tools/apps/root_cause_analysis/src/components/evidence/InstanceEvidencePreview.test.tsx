import type { CogniteClient } from "@cognite/sdk";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { InstanceEvidencePreview } from "@/components/evidence/InstanceEvidencePreview";
import {
	InstanceDetailsContext,
	type InstanceDetailsContextType,
} from "@/hooks/useInstanceDetails";
import { getInstancePreviewConfigForKind } from "@/services/cdfViews";
import type { ResolvedAsset } from "@/types/asset";

function renderWithContext(
	fetchInstancePreviewDetails: InstanceDetailsContextType["fetchInstancePreviewDetails"]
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
					fetchInstancePreviewDetails,
					fetchRelatedInstanceDetails: vi.fn(),
				}}
			>
				<InstanceEvidencePreview
					instance={{ space: "sp", externalId: "wo-1" }}
					kind="workOrder"
				/>
			</InstanceDetailsContext.Provider>
		</QueryClientProvider>
	);
}

describe(InstanceEvidencePreview.name, () => {
	it("shows loading state while details are being fetched", () => {
		const neverResolves = vi.fn(() => new Promise<ResolvedAsset>(() => {}));
		renderWithContext(neverResolves);

		expect(screen.getByText(/Loading .* details/i)).toBeInTheDocument();
	});

	it("renders error message when fetching details fails", async () => {
		const failingFetch = vi.fn(() =>
			Promise.reject(new Error("Work order fetch failed"))
		);
		renderWithContext(failingFetch);

		await waitFor(() => {
			expect(screen.getByText("Work order fetch failed")).toBeInTheDocument();
		});
	});

	it("renders resolved instance properties when fetch succeeds", async () => {
		const displayProp =
			getInstancePreviewConfigForKind("workOrder").priorityProperties.find(
				(prop) => prop !== "name" && prop !== "description"
			) ?? "status";
		const resolved: ResolvedAsset = {
			space: "sp",
			externalId: "wo-1",
			name: "Pump Seal Replacement",
			description: "",
			properties: { [displayProp]: "OPEN-WO-1" },
		};
		const succeedingFetch = vi.fn(() => Promise.resolve(resolved));
		renderWithContext(succeedingFetch);

		await waitFor(() => {
			expect(screen.getByText("OPEN-WO-1")).toBeInTheDocument();
		});
	});
});
