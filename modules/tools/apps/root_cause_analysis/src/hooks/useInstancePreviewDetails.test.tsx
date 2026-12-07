import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { renderHook, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import {
	InstancePreviewDetailsContext,
	type InstancePreviewDetailsContextType,
	useInstancePreviewDetails,
} from "@/hooks/useInstancePreviewDetails";
import type { InstanceRef } from "@/services/dataRetrievalTypes";
import type { InstanceKind } from "@/services/fetchInstanceDetails";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";
import type { ResolvedAsset } from "@/types/asset";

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

function createWrapper(
	deps: InstancePreviewDetailsContextType
): ComponentType<{ children: ReactNode }> {
	const queryClient = new QueryClient({
		defaultOptions: {
			queries: {
				retry: false,
			},
		},
	});

	return ({ children }) => (
		<QueryClientProvider client={queryClient}>
			<InstancePreviewDetailsContext.Provider value={deps}>
				{children}
			</InstancePreviewDetailsContext.Provider>
		</QueryClientProvider>
	);
}

describe(useInstancePreviewDetails.name, () => {
	let mockUseCogniteSdk: ReturnType<typeof vi.fn>;
	let mockFetchInstancePreviewDetails: ReturnType<typeof vi.fn>;
	let deps: InstancePreviewDetailsContextType;

	beforeEach(() => {
		mockUseCogniteSdk = vi.fn(() => createMockCogniteClient());
		mockFetchInstancePreviewDetails = vi.fn();
		deps = {
			useCogniteSdk:
				mockUseCogniteSdk as InstancePreviewDetailsContextType["useCogniteSdk"],
			fetchInstancePreviewDetails:
				mockFetchInstancePreviewDetails as InstancePreviewDetailsContextType["fetchInstancePreviewDetails"],
		};
	});

	it("fetches and returns preview details when sdk and ref are provided", async () => {
		const sdk = createMockCogniteClient();
		mockUseCogniteSdk.mockReturnValue(sdk);
		mockFetchInstancePreviewDetails.mockResolvedValue(sampleAsset);

		const { result } = renderHook(
			() => useInstancePreviewDetails(sampleRef, "workOrder"),
			{ wrapper: createWrapper(deps) }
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
		const { result } = renderHook(
			() => useInstancePreviewDetails(null, "notification"),
			{ wrapper: createWrapper(deps) }
		);

		expect(result.current.fetchStatus).toBe("idle");
		expect(result.current.data).toBeUndefined();
		expect(mockFetchInstancePreviewDetails).not.toHaveBeenCalled();
	});

	it("stays idle and does not fetch when sdk is unavailable", () => {
		mockUseCogniteSdk.mockReturnValue(undefined);

		const { result } = renderHook(
			() => useInstancePreviewDetails(sampleRef, "file"),
			{ wrapper: createWrapper(deps) }
		);

		expect(result.current.fetchStatus).toBe("idle");
		expect(mockFetchInstancePreviewDetails).not.toHaveBeenCalled();
	});

	it("surfaces an error when fetchInstancePreviewDetails rejects", async () => {
		mockFetchInstancePreviewDetails.mockRejectedValue(
			new Error("Instance not found")
		);

		const { result } = renderHook(
			() => useInstancePreviewDetails(sampleRef, "timeSeries"),
			{ wrapper: createWrapper(deps) }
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
				wrapper: createWrapper(deps),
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
