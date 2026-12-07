import { useCogniteSdk } from "@cognite/app-sdk/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderHook, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { useInstancePreviewDetails } from "@/hooks/useInstancePreviewDetails";
import type { InstanceRef } from "@/services/dataRetrievalTypes";
import type { InstanceKind } from "@/services/fetchInstanceDetails";
import { fetchInstancePreviewDetails } from "@/services/fetchInstancePreviewDetails";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";
import type { ResolvedAsset } from "@/types/asset";

// Isolates hook tests from CDF preview detail network calls
vi.mock("@/services/fetchInstancePreviewDetails");

const mockUseCogniteSdk = vi.mocked(useCogniteSdk);
const mockFetchInstancePreviewDetails = vi.mocked(fetchInstancePreviewDetails);

const sampleRef: InstanceRef = {
	space: "cdf_cdm",
	externalId: "wo-123",
};

const sampleAsset: ResolvedAsset = {
	space: "cdf_cdm",
	externalId: "wo-123",
	name: "Pump Overhaul",
	description: "Scheduled maintenance",
	properties: { status: "open" },
};

function createWrapper(): ComponentType<{ children: ReactNode }> {
	const queryClient = new QueryClient({
		defaultOptions: {
			queries: {
				retry: false,
			},
		},
	});

	return ({ children }) => (
		<QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
	);
}

describe(useInstancePreviewDetails.name, () => {
	beforeEach(() => {
		vi.clearAllMocks();
	});

	it("fetches and returns preview details when sdk and ref are provided", async () => {
		const sdk = createMockCogniteClient();
		mockUseCogniteSdk.mockReturnValue(sdk);
		mockFetchInstancePreviewDetails.mockResolvedValue(sampleAsset);

		const { result } = renderHook(
			() => useInstancePreviewDetails(sampleRef, "workOrder"),
			{ wrapper: createWrapper() }
		);

		await waitFor(() => expect(result.current.isSuccess).toBe(true));

		expect(result.current.data).toEqual(sampleAsset);
		expect(mockFetchInstancePreviewDetails).toHaveBeenCalledWith(
			sdk,
			sampleRef,
			"workOrder"
		);
	});

	it("stays idle and does not fetch when ref is null", () => {
		mockUseCogniteSdk.mockReturnValue(createMockCogniteClient());

		const { result } = renderHook(
			() => useInstancePreviewDetails(null, "notification"),
			{ wrapper: createWrapper() }
		);

		expect(result.current.fetchStatus).toBe("idle");
		expect(result.current.data).toBeUndefined();
		expect(mockFetchInstancePreviewDetails).not.toHaveBeenCalled();
	});

	it("stays idle and does not fetch when sdk is unavailable", () => {
		mockUseCogniteSdk.mockReturnValue(undefined as never);

		const { result } = renderHook(
			() => useInstancePreviewDetails(sampleRef, "file"),
			{ wrapper: createWrapper() }
		);

		expect(result.current.fetchStatus).toBe("idle");
		expect(mockFetchInstancePreviewDetails).not.toHaveBeenCalled();
	});

	it("surfaces an error when fetchInstancePreviewDetails rejects", async () => {
		mockUseCogniteSdk.mockReturnValue(createMockCogniteClient());
		mockFetchInstancePreviewDetails.mockRejectedValue(
			new Error("Instance not found")
		);

		const { result } = renderHook(
			() => useInstancePreviewDetails(sampleRef, "timeSeries"),
			{ wrapper: createWrapper() }
		);

		await waitFor(() => expect(result.current.isError).toBe(true));

		expect(result.current.error?.message).toBe("Instance not found");
	});

	it("refetches when kind or ref changes", async () => {
		const sdk = createMockCogniteClient();
		mockUseCogniteSdk.mockReturnValue(sdk);
		mockFetchInstancePreviewDetails.mockResolvedValue(sampleAsset);

		const { result, rerender } = renderHook(
			({ ref, kind }: { ref: InstanceRef | null; kind: InstanceKind }) =>
				useInstancePreviewDetails(ref, kind),
			{
				wrapper: createWrapper(),
				initialProps: { ref: sampleRef, kind: "workOrder" as InstanceKind },
			}
		);

		await waitFor(() => expect(result.current.isSuccess).toBe(true));
		expect(mockFetchInstancePreviewDetails).toHaveBeenCalledTimes(1);

		const nextRef: InstanceRef = { space: "cdf_cdm", externalId: "notif-456" };
		rerender({ ref: nextRef, kind: "notification" });

		await waitFor(() =>
			expect(mockFetchInstancePreviewDetails).toHaveBeenCalledTimes(2)
		);
		expect(mockFetchInstancePreviewDetails).toHaveBeenLastCalledWith(
			sdk,
			nextRef,
			"notification"
		);
	});
});
