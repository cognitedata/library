import type { CogniteClient } from "@cognite/sdk";
import { act, renderHook, waitFor } from "@testing-library/react";
import { createElement, type ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { createMockNavigation } from "@/test/createMockNavigation";
import {
	SourceRefResolverContext,
	type SourceRefResolverContextType,
	useSourceRefResolver,
} from "./useSourceRefResolver";

function createWrapper(deps: SourceRefResolverContextType) {
	return ({ children }: { children: ReactNode }) =>
		createElement(SourceRefResolverContext.Provider, { value: deps }, children);
}

describe(useSourceRefResolver.name, () => {
	let mockAppend: ReturnType<
		typeof vi.fn<
			ReturnType<typeof createMockNavigation>["appendInvestigationEvidenceItem"]
		>
	>;
	let mockResolveSourceRefsBatch: ReturnType<typeof vi.fn>;
	let deps: SourceRefResolverContextType;

	beforeEach(() => {
		mockAppend =
			vi.fn<
				ReturnType<
					typeof createMockNavigation
				>["appendInvestigationEvidenceItem"]
			>();
		mockResolveSourceRefsBatch = vi.fn();
		deps = {
			useCogniteSdk: () => ({ project: "test-project" }) as CogniteClient,
			useNavigation: () =>
				createMockNavigation({
					investigationEvidenceCache: {
						"session-1": {
							files: [],
							timeSeries: [],
							workOrders: [],
							notifications: [],
							assets: [],
						},
					},
					appendInvestigationEvidenceItem: mockAppend,
				}),
			resolveSourceRefsBatch:
				mockResolveSourceRefsBatch as SourceRefResolverContextType["resolveSourceRefsBatch"],
		};
	});

	it("appends resolved registry refs to the investigation cache", async () => {
		mockResolveSourceRefsBatch.mockResolvedValue({
			registry: new Map([
				[
					"timeseries:cdf_cdm:ts-1",
					{
						space: "cdf_cdm",
						externalId: "ts-1",
						name: "Pressure",
						properties: {},
					},
				],
			]),
			relatedAssets: new Map(),
		});

		const { result } = renderHook(() => useSourceRefResolver("session-1"), {
			wrapper: createWrapper(deps),
		});

		act(() => {
			result.current.ensureResolved({
				type: "timeseries",
				space: "cdf_cdm",
				externalId: "ts-1",
			});
		});

		await waitFor(() => {
			expect(mockAppend).toHaveBeenCalledWith(
				"session-1",
				"timeSeries",
				expect.objectContaining({ externalId: "ts-1", name: "Pressure" })
			);
		});
	});

	it("appends resolved asset refs to the assets bucket", async () => {
		mockResolveSourceRefsBatch.mockResolvedValue({
			registry: new Map(),
			relatedAssets: new Map([
				[
					"asset:cdf_cdm:eq-1",
					{
						resolvedType: "equipment",
						ref: {
							space: "cdf_cdm",
							externalId: "eq-1",
							type: "equipment",
							name: "Compressor",
						},
					},
				],
			]),
		});

		const { result } = renderHook(() => useSourceRefResolver("session-1"), {
			wrapper: createWrapper(deps),
		});

		act(() => {
			result.current.ensureResolved({
				type: "asset",
				space: "cdf_cdm",
				externalId: "eq-1",
			});
		});

		await waitFor(() => {
			expect(mockAppend).toHaveBeenCalledWith(
				"session-1",
				"assets",
				expect.objectContaining({ externalId: "eq-1", type: "equipment" })
			);
		});
	});

	it("batches multiple ensureResolved calls into one CDF batch", async () => {
		mockResolveSourceRefsBatch.mockResolvedValue({
			registry: new Map([
				[
					"timeseries:cdf_cdm:ts-1",
					{
						space: "cdf_cdm",
						externalId: "ts-1",
						name: "Pressure",
						properties: {},
					},
				],
				[
					"file:cdf_cdm:f-1",
					{
						space: "cdf_cdm",
						externalId: "f-1",
						name: "Manual",
						properties: {},
					},
				],
			]),
			relatedAssets: new Map(),
		});

		const { result } = renderHook(() => useSourceRefResolver("session-1"), {
			wrapper: createWrapper(deps),
		});

		act(() => {
			result.current.ensureResolved({
				type: "timeseries",
				space: "cdf_cdm",
				externalId: "ts-1",
			});
			result.current.ensureResolved({
				type: "file",
				space: "cdf_cdm",
				externalId: "f-1",
			});
		});

		await waitFor(() => {
			expect(mockResolveSourceRefsBatch).toHaveBeenCalledTimes(1);
			expect(mockResolveSourceRefsBatch).toHaveBeenCalledWith(
				{ project: "test-project" },
				[
					{ type: "timeseries", space: "cdf_cdm", externalId: "ts-1" },
					{ type: "file", space: "cdf_cdm", externalId: "f-1" },
				]
			);
		});
		expect(mockAppend).toHaveBeenCalledTimes(2);
	});

	it("does not call CDF without a session key", async () => {
		const { result } = renderHook(() => useSourceRefResolver(null), {
			wrapper: createWrapper(deps),
		});

		act(() => {
			result.current.ensureResolved({
				type: "file",
				space: "cdf_cdm",
				externalId: "f-1",
			});
		});

		await waitFor(() => {
			expect(mockResolveSourceRefsBatch).not.toHaveBeenCalled();
		});
		expect(mockAppend).not.toHaveBeenCalled();
	});
});
