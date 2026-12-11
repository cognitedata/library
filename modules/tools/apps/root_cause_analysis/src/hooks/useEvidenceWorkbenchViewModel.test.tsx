import { act } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { removedEvidence } from "@/__mocks__/investigation";
import {
	EvidenceWorkbenchViewModelContext,
	type EvidenceWorkbenchViewModelContextType,
	useEvidenceWorkbenchViewModel,
} from "@/hooks/useEvidenceWorkbenchViewModel";
import type { ParsedEvidence } from "@/services/dataRetrievalTypes";
import { createMockNavigation } from "@/test/createMockNavigation";
import { renderHookWithDeps } from "@/test/renderWithDeps";

const cacheKey = "session-1";

describe(useEvidenceWorkbenchViewModel.name, () => {
	const togglePreview = vi.fn();
	const closePreview = vi.fn();
	const removeEvidenceItems = vi.fn();
	const restoreEvidenceItems = vi.fn();
	let mockUseNavigation: ReturnType<
		typeof vi.fn<EvidenceWorkbenchViewModelContextType["useNavigation"]>
	>;
	let mockUseEvidencePreview: ReturnType<
		typeof vi.fn<EvidenceWorkbenchViewModelContextType["useEvidencePreview"]>
	>;
	let mockContext: EvidenceWorkbenchViewModelContextType;

	beforeEach(() => {
		togglePreview.mockReset();
		closePreview.mockReset();
		removeEvidenceItems.mockReset();
		restoreEvidenceItems.mockReset();

		mockUseEvidencePreview = vi.fn(() => ({
			preview: null,
			openPreview: vi.fn(),
			closePreview,
			togglePreview,
			isPreviewOpen: vi.fn(() => false),
		}));

		mockUseNavigation = vi.fn(() =>
			createMockNavigation({
				removedFromEvidence: {},
				removeEvidenceItems,
				restoreEvidenceItems,
				isEvidenceRemoved: vi.fn(() => false),
			})
		);

		mockContext = {
			useNavigation: mockUseNavigation,
			useEvidencePreview: mockUseEvidencePreview,
		};
	});

	it("curates removed evidence when showRemoved is false and shows all when true", () => {
		const evidence = createSampleEvidence();
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				removedFromEvidence: {
					[cacheKey]: removedEvidence("timeSeries", "cdf_cdm:ts-1"),
				},
				removeEvidenceItems,
				restoreEvidenceItems,
				isEvidenceRemoved: vi.fn(
					(_key, kind, itemKey) =>
						kind === "timeSeries" && itemKey === "cdf_cdm:ts-1"
				),
			})
		);

		const { result, rerender } = renderHookWithDeps(
			EvidenceWorkbenchViewModelContext,
			mockContext,
			({ showRemoved }: { showRemoved: boolean }) =>
				useEvidenceWorkbenchViewModel({
					cacheKey,
					evidence,
					activeTab: "timeSeries",
					showRemoved,
				}),
			{ initialProps: { showRemoved: false } }
		);

		expect(mockUseNavigation).toHaveBeenCalled();
		expect(result.current.activeTabRemovedCount).toBe(1);
		expect(result.current.displayEvidence.timeSeries).toHaveLength(1);
		expect(result.current.displayEvidence.timeSeries[0]?.externalId).toBe(
			"ts-2"
		);

		rerender({ showRemoved: true });
		expect(result.current.displayEvidence.timeSeries).toHaveLength(2);
	});

	it("toggles all flat items out and closes matching active preview", () => {
		const evidence = createSampleEvidence();
		mockUseEvidencePreview.mockReturnValue({
			preview: {
				kind: "timeSeries",
				ref: evidence.timeSeries[0],
			},
			openPreview: vi.fn(),
			closePreview,
			togglePreview,
			isPreviewOpen: vi.fn(() => false),
		});

		const { result } = renderHookWithDeps(
			EvidenceWorkbenchViewModelContext,
			mockContext,
			() =>
				useEvidenceWorkbenchViewModel({
					cacheKey,
					evidence,
					activeTab: "timeSeries",
					showRemoved: false,
				})
		);

		act(() => {
			result.current.toggleItems("timeSeries", evidence.timeSeries, false);
		});

		expect(removeEvidenceItems).toHaveBeenCalledWith(cacheKey, [
			{ kind: "timeSeries", itemKey: "cdf_cdm:ts-1" },
			{ kind: "timeSeries", itemKey: "cdf_cdm:ts-2" },
		]);
		expect(closePreview).toHaveBeenCalledOnce();
	});

	it("restores only removed flat items when toggling all on", () => {
		const evidence = createSampleEvidence();
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				removedFromEvidence: {
					[cacheKey]: removedEvidence("timeSeries", "cdf_cdm:ts-1"),
				},
				removeEvidenceItems,
				restoreEvidenceItems,
				isEvidenceRemoved: vi.fn(
					(_key, kind, itemKey) =>
						kind === "timeSeries" && itemKey === "cdf_cdm:ts-1"
				),
			})
		);

		const { result } = renderHookWithDeps(
			EvidenceWorkbenchViewModelContext,
			mockContext,
			() =>
				useEvidenceWorkbenchViewModel({
					cacheKey,
					evidence,
					activeTab: "timeSeries",
					showRemoved: false,
				})
		);

		act(() => {
			result.current.toggleItems("timeSeries", evidence.timeSeries, true);
		});

		expect(restoreEvidenceItems).toHaveBeenCalledWith(cacheKey, [
			{ kind: "timeSeries", itemKey: "cdf_cdm:ts-1" },
		]);
	});

	it("builds file category rows, tracks open sections, and closes preview on file category removal", () => {
		const evidence = createSampleEvidence();
		mockUseEvidencePreview.mockReturnValue({
			preview: {
				kind: "file",
				ref: evidence.files[0],
			},
			openPreview: vi.fn(),
			closePreview,
			togglePreview,
			isPreviewOpen: vi.fn(() => false),
		});

		const { result } = renderHookWithDeps(
			EvidenceWorkbenchViewModelContext,
			mockContext,
			() =>
				useEvidenceWorkbenchViewModel({
					cacheKey,
					evidence,
					activeTab: "files",
					showRemoved: false,
				})
		);

		expect(result.current.fileCategoryRows).toHaveLength(1);
		expect(result.current.visibleOpenFileSections).toEqual([
			result.current.fileCategoryRows[0].key,
		]);

		act(() => {
			result.current.toggleItems(
				"files",
				result.current.fileCategoryRows[0].files,
				false
			);
		});

		expect(removeEvidenceItems).toHaveBeenCalledWith(cacheKey, [
			{ kind: "files", itemKey: "models:file-1" },
		]);
		expect(closePreview).toHaveBeenCalledOnce();
	});

	it("removes a single file item and closes preview when it matches", () => {
		const evidence = createSampleEvidence();
		mockUseEvidencePreview.mockReturnValue({
			preview: {
				kind: "file",
				ref: evidence.files[0],
			},
			openPreview: vi.fn(),
			closePreview,
			togglePreview,
			isPreviewOpen: vi.fn(() => false),
		});

		const { result } = renderHookWithDeps(
			EvidenceWorkbenchViewModelContext,
			mockContext,
			() =>
				useEvidenceWorkbenchViewModel({
					cacheKey,
					evidence,
					activeTab: "files",
					showRemoved: false,
				})
		);

		act(() => {
			result.current.removeItem("files", "models:file-1");
		});

		expect(removeEvidenceItems).toHaveBeenCalledWith(cacheKey, [
			{ kind: "files", itemKey: "models:file-1" },
		]);
		expect(closePreview).toHaveBeenCalledOnce();
	});
});

function createSampleEvidence(): ParsedEvidence {
	return {
		files: [
			{
				space: "models",
				externalId: "file-1",
				name: "Manual",
				fileCategory: {
					space: "models",
					externalId: "manuals",
					name: "Manuals",
				},
			},
		],
		timeSeries: [
			{ space: "cdf_cdm", externalId: "ts-1", name: "Pressure" },
			{ space: "cdf_cdm", externalId: "ts-2", name: "Temperature" },
		],
		workOrders: [],
		notifications: [],
		assets: [
			{
				space: "cdf_cdm",
				externalId: "eq-1",
				name: "Motor",
				type: "equipment",
			},
		],
	};
}
