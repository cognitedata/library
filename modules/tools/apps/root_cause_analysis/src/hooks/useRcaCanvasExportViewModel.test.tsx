import { act, renderHook, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import type { CanvasSummary } from "@/canvas-builder";
import {
	RcaCanvasExportViewModelContext,
	type RcaCanvasExportViewModelContextType,
	useRcaCanvasExportViewModel,
} from "@/hooks/useRcaCanvasExportViewModel";

type CanvasConfig = ReturnType<
	RcaCanvasExportViewModelContextType["getCanvasConfig"]
>;

import { createEmptyParsedEvidence } from "@/services/dataRetrievalTypes";
import { buildInvestigationRcaCatalog } from "@/services/rcaDataCatalog";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";
import type { StartingPointData } from "@/types/startingPoint";

const startingPoint: StartingPointData = {
	asset: {
		space: "cdf_cdm",
		externalId: "pump-1",
		name: "Feed Pump",
		description: "Main pump",
	},
	problemDescription: "High vibration on bearing",
};

const evidence = createEmptyParsedEvidence();
const rcaText = "# Root cause analysis report";

function defaultParams(
	overrides: Partial<Parameters<typeof useRcaCanvasExportViewModel>[0]> = {}
) {
	return {
		startingPoint,
		rcaText,
		evidence,
		...overrides,
	};
}

describe(useRcaCanvasExportViewModel.name, () => {
	let mockCreateEmptyCanvas: ReturnType<
		typeof vi.fn<RcaCanvasExportViewModelContextType["createEmptyCanvas"]>
	>;
	let mockFindCanvasesByNamePrefix: ReturnType<
		typeof vi.fn<
			RcaCanvasExportViewModelContextType["findCanvasesByNamePrefix"]
		>
	>;
	let mockSelectUniqueCanvasName: ReturnType<
		typeof vi.fn<RcaCanvasExportViewModelContextType["selectUniqueCanvasName"]>
	>;
	let mockUniqueCanvasName: ReturnType<
		typeof vi.fn<RcaCanvasExportViewModelContextType["uniqueCanvasName"]>
	>;
	let mockResolveCanvasFusionLink: ReturnType<
		typeof vi.fn<RcaCanvasExportViewModelContextType["resolveCanvasFusionLink"]>
	>;
	let mockResetCanvasShell: ReturnType<
		typeof vi.fn<RcaCanvasExportViewModelContextType["resetCanvasShell"]>
	>;
	let mockPopulateRcaCanvasFromReport: ReturnType<
		typeof vi.fn<
			RcaCanvasExportViewModelContextType["populateRcaCanvasFromReport"]
		>
	>;
	let wrapper: ComponentType<{ children: ReactNode }>;

	beforeEach(() => {
		mockFindCanvasesByNamePrefix = vi.fn(async () => []);
		mockSelectUniqueCanvasName = vi.fn(
			(taken: readonly string[], base: string) => {
				const trimmed = base.trim();
				return taken.includes(trimmed) ? `${trimmed} (2)` : trimmed;
			}
		);
		mockUniqueCanvasName = vi.fn(async (_sdk, base: string) => base);
		mockCreateEmptyCanvas = vi.fn(async () => "canvas-new");
		mockResolveCanvasFusionLink = vi.fn(
			async () => "https://fusion.test/canvas/canvas-new"
		);
		mockResetCanvasShell = vi.fn(async () => undefined);
		mockPopulateRcaCanvasFromReport = vi.fn(async () => ({
			warnings: [],
			itemsPlaced: 0,
			nodesWritten: 0,
		}));

		const mockContext: RcaCanvasExportViewModelContextType = {
			useCogniteSdk: vi.fn(() => createMockCogniteClient()),
			getCanvasConfig: () =>
				({ canvasInstanceContainerId: "instances" }) as CanvasConfig,
			createEmptyCanvas: mockCreateEmptyCanvas,
			findCanvasesByNamePrefix: mockFindCanvasesByNamePrefix,
			selectUniqueCanvasName: mockSelectUniqueCanvasName,
			uniqueCanvasName: mockUniqueCanvasName,
			resolveCanvasFusionLink: mockResolveCanvasFusionLink,
			resetCanvasShell: mockResetCanvasShell,
			populateRcaCanvasFromReport: mockPopulateRcaCanvasFromReport,
			buildInvestigationRcaCatalog,
		};
		wrapper = ({ children }) => (
			<RcaCanvasExportViewModelContext.Provider value={mockContext}>
				{children}
			</RcaCanvasExportViewModelContext.Provider>
		);
	});

	it("creates and populates a canvas when no name conflict exists", async () => {
		const { result } = renderHook(
			() => useRcaCanvasExportViewModel(defaultParams()),
			{ wrapper }
		);

		act(() => {
			result.current.startCreate();
		});

		await waitFor(() => {
			expect(result.current.status).toBe("success");
		});

		expect(result.current.progress).toEqual({
			message: "Canvas ready",
			percent: 100,
		});

		expect(mockFindCanvasesByNamePrefix).toHaveBeenCalledWith(
			expect.anything(),
			"RCA - Feed Pump"
		);
		expect(mockCreateEmptyCanvas).toHaveBeenCalled();
		expect(mockPopulateRcaCanvasFromReport).toHaveBeenCalled();
		expect(result.current.result).toEqual({
			canvasId: "canvas-new",
			canvasLink: "https://fusion.test/canvas/canvas-new",
		});
		expect(result.current.showOpenPrompt).toBe(true);
		expect(result.current.error).toBeNull();
	});

	it("passes starting-point problem and notification into canvas population", async () => {
		const notification = {
			space: "ops",
			externalId: "notif-001",
			title: "Vibration alarm",
			description: "Exceeded threshold",
		};
		const customStartingPoint = {
			asset: {
				space: "cdf_cdm",
				externalId: "pump-1",
				name: "Feed Pump",
			},
			problemDescription: "High vibration on bearing",
			notification,
		};
		const { result } = renderHook(
			() =>
				useRcaCanvasExportViewModel(
					defaultParams({
						startingPoint: customStartingPoint,
					})
				),
			{ wrapper }
		);

		act(() => {
			result.current.startCreate();
		});

		await waitFor(() => {
			expect(result.current.status).toBe("success");
		});

		expect(mockPopulateRcaCanvasFromReport).toHaveBeenCalledWith(
			expect.anything(),
			expect.anything(),
			"canvas-new",
			expect.objectContaining({
				startingPoint: customStartingPoint,
			})
		);
	});

	it("surfaces conflict when a canvas with the same name already exists", async () => {
		mockFindCanvasesByNamePrefix.mockResolvedValue([
			{
				externalId: "canvas-existing",
				space: "canvas-space",
				name: "RCA - Feed Pump",
			},
		]);
		mockSelectUniqueCanvasName.mockReturnValue("RCA - Feed Pump (2)");

		const { result } = renderHook(
			() => useRcaCanvasExportViewModel(defaultParams()),
			{ wrapper }
		);

		act(() => {
			result.current.startCreate();
		});

		await waitFor(() => {
			expect(result.current.isConflictDialogOpen).toBe(true);
		});

		expect(result.current.conflict).toHaveLength(1);
		expect(result.current.suggestedNewName).toBe("RCA - Feed Pump (2)");
		expect(result.current.canOverwrite).toBe(true);
		expect(mockCreateEmptyCanvas).not.toHaveBeenCalled();
	});

	it("checks the name with a single prefix fetch on conflict", async () => {
		mockFindCanvasesByNamePrefix.mockResolvedValue([
			{
				externalId: "canvas-existing",
				space: "canvas-space",
				name: "RCA - Feed Pump",
			},
			{
				externalId: "canvas-existing-2",
				space: "canvas-space",
				name: "RCA - Feed Pump (2)",
			},
		]);

		const { result } = renderHook(
			() => useRcaCanvasExportViewModel(defaultParams()),
			{ wrapper }
		);

		act(() => {
			result.current.startCreate();
		});

		await waitFor(() => {
			expect(result.current.isConflictDialogOpen).toBe(true);
		});

		expect(mockFindCanvasesByNamePrefix).toHaveBeenCalledTimes(1);
		expect(mockFindCanvasesByNamePrefix).toHaveBeenCalledWith(
			expect.anything(),
			"RCA - Feed Pump"
		);
		expect(mockSelectUniqueCanvasName).toHaveBeenCalledWith(
			["RCA - Feed Pump", "RCA - Feed Pump (2)"],
			"RCA - Feed Pump"
		);
		expect(mockUniqueCanvasName).not.toHaveBeenCalled();
	});

	it("overwrites a single existing canvas when confirmed", async () => {
		mockFindCanvasesByNamePrefix.mockResolvedValue([
			{
				externalId: "canvas-existing",
				space: "canvas-space",
				name: "RCA - Feed Pump",
			},
		]);
		mockSelectUniqueCanvasName.mockReturnValue("RCA - Feed Pump (2)");
		mockResolveCanvasFusionLink.mockResolvedValue(
			"https://fusion.test/canvas/canvas-existing"
		);

		const { result } = renderHook(
			() => useRcaCanvasExportViewModel(defaultParams()),
			{ wrapper }
		);

		act(() => {
			result.current.startCreate();
		});

		await waitFor(() => {
			expect(result.current.isConflictDialogOpen).toBe(true);
		});

		act(() => {
			result.current.confirmOverwrite();
		});

		expect(result.current.isConflictDialogOpen).toBe(false);
		expect(result.current.isBusy).toBe(true);

		await waitFor(() => {
			expect(result.current.status).toBe("success");
		});

		expect(mockResetCanvasShell).toHaveBeenCalledWith(
			expect.anything(),
			expect.anything(),
			"canvas-existing",
			"RCA - Feed Pump"
		);
		expect(mockCreateEmptyCanvas).not.toHaveBeenCalled();
		expect(result.current.result?.canvasId).toBe("canvas-existing");
	});

	it("creates a canvas with a unique name when conflict is resolved with a new name", async () => {
		mockFindCanvasesByNamePrefix.mockResolvedValue([
			{
				externalId: "canvas-existing",
				space: "canvas-space",
				name: "RCA - Feed Pump",
			},
			{
				externalId: "canvas-existing-dup",
				space: "canvas-space",
				name: "RCA - Feed Pump",
			},
			{
				externalId: "canvas-existing-2",
				space: "canvas-space",
				name: "RCA - Feed Pump (2)",
			},
		]);
		mockSelectUniqueCanvasName.mockReturnValue("RCA - Feed Pump (3)");
		mockCreateEmptyCanvas.mockResolvedValue("canvas-unique");

		const { result } = renderHook(
			() => useRcaCanvasExportViewModel(defaultParams()),
			{ wrapper }
		);

		act(() => {
			result.current.startCreate();
		});

		await waitFor(() => {
			expect(result.current.isConflictDialogOpen).toBe(true);
		});

		expect(result.current.canOverwrite).toBe(false);

		act(() => {
			result.current.confirmNewName();
		});

		expect(result.current.isConflictDialogOpen).toBe(false);
		expect(result.current.isBusy).toBe(true);

		await waitFor(() => {
			expect(result.current.status).toBe("success");
		});

		expect(mockCreateEmptyCanvas).toHaveBeenCalledWith(
			expect.anything(),
			expect.anything(),
			"RCA - Feed Pump (3)"
		);
	});

	it("cancels conflict dialog and returns to idle", async () => {
		mockFindCanvasesByNamePrefix.mockResolvedValue([
			{
				externalId: "canvas-existing",
				space: "canvas-space",
				name: "RCA - Feed Pump",
			},
		]);
		mockSelectUniqueCanvasName.mockReturnValue("RCA - Feed Pump (2)");

		const { result } = renderHook(
			() => useRcaCanvasExportViewModel(defaultParams()),
			{ wrapper }
		);

		act(() => {
			result.current.startCreate();
		});

		await waitFor(() => {
			expect(result.current.isConflictDialogOpen).toBe(true);
		});

		act(() => {
			result.current.cancelConflict();
		});

		expect(result.current.isConflictDialogOpen).toBe(false);
		expect(result.current.conflict).toBeNull();
		expect(result.current.status).toBe("idle");
		expect(result.current.progress).toBeNull();
		expect(result.current.showOpenPrompt).toBe(false);
	});

	it("reports population failure after canvas creation", async () => {
		mockPopulateRcaCanvasFromReport.mockRejectedValue(
			new Error("Layout failed")
		);

		const { result } = renderHook(
			() => useRcaCanvasExportViewModel(defaultParams()),
			{ wrapper }
		);

		act(() => {
			result.current.startCreate();
		});

		await waitFor(() => {
			expect(result.current.status).toBe("error");
		});

		expect(result.current.error?.message).toContain(
			"Canvas created but population failed"
		);
		expect(result.current.showOpenPrompt).toBe(true);
		expect(result.current.result?.canvasId).toBe("canvas-new");
	});

	it("skips population when RCA text is empty", async () => {
		const { result } = renderHook(
			() => useRcaCanvasExportViewModel(defaultParams({ rcaText: "   " })),
			{ wrapper }
		);

		act(() => {
			result.current.startCreate();
		});

		await waitFor(() => {
			expect(result.current.status).toBe("error");
		});

		expect(result.current.error?.message).toContain(
			"RCA analysis and evidence are required"
		);
		expect(mockFindCanvasesByNamePrefix).not.toHaveBeenCalled();
	});

	it("sets error when asset name is missing", async () => {
		const { result } = renderHook(
			() =>
				useRcaCanvasExportViewModel(
					defaultParams({
						startingPoint: {
							...startingPoint,
							asset: { ...startingPoint.asset, name: "" },
						},
					})
				),
			{ wrapper }
		);

		act(() => {
			result.current.startCreate();
		});

		expect(result.current.status).toBe("error");
		expect(result.current.error?.message).toBe("No primary asset selected");
	});

	it("reports progress while export is running", async () => {
		let resolveFind: ((value: CanvasSummary[]) => void) | undefined;
		mockFindCanvasesByNamePrefix.mockImplementation(
			() =>
				new Promise<CanvasSummary[]>((resolve) => {
					resolveFind = resolve;
				})
		);

		const { result } = renderHook(
			() => useRcaCanvasExportViewModel(defaultParams()),
			{ wrapper }
		);

		act(() => {
			result.current.startCreate();
		});

		await waitFor(() => {
			expect(result.current.progress?.message).toBe(
				"Checking for existing canvases…"
			);
		});

		act(() => {
			resolveFind?.([]);
		});

		await waitFor(() => {
			expect(result.current.status).toBe("success");
		});
	});

	it("resets state back to idle", async () => {
		const { result } = renderHook(
			() => useRcaCanvasExportViewModel(defaultParams()),
			{ wrapper }
		);

		act(() => {
			result.current.startCreate();
		});

		await waitFor(() => {
			expect(result.current.status).toBe("success");
		});

		act(() => {
			result.current.reset();
		});

		expect(result.current.status).toBe("idle");
		expect(result.current.result).toBeNull();
		expect(result.current.error).toBeNull();
		expect(result.current.conflict).toBeNull();
		expect(result.current.progress).toBeNull();
		expect(result.current.showOpenPrompt).toBe(false);
	});

	it("opens the result canvas link and dismisses the prompt", async () => {
		const popup = createMockPopup();
		const openSpy = vi.spyOn(window, "open").mockReturnValue(popup);
		const { result } = renderHook(
			() => useRcaCanvasExportViewModel(defaultParams()),
			{ wrapper }
		);

		act(() => {
			result.current.startCreate();
		});

		await waitFor(() => {
			expect(result.current.status).toBe("success");
		});

		let opened = false;
		act(() => {
			opened = result.current.openResultCanvas();
		});

		expect(opened).toBe(true);
		expect(openSpy).toHaveBeenCalledWith(
			"https://fusion.test/canvas/canvas-new",
			"_blank"
		);
		expect(popup.opener).toBeNull();
		expect(result.current.showOpenPrompt).toBe(false);

		openSpy.mockRestore();
	});

	it("does not open a window when there is no canvas result", () => {
		const openSpy = vi.spyOn(window, "open");
		const { result } = renderHook(
			() => useRcaCanvasExportViewModel(defaultParams()),
			{ wrapper }
		);

		let opened = true;
		act(() => {
			opened = result.current.openResultCanvas();
		});

		expect(opened).toBe(false);
		expect(openSpy).not.toHaveBeenCalled();

		openSpy.mockRestore();
	});

	it("does not reset (delete children of) the existing canvas before population has succeeded", async () => {
		const resetCalls: string[] = [];
		let resetHappenedBeforePopulate: boolean | undefined;
		mockFindCanvasesByNamePrefix.mockResolvedValue([
			{
				externalId: "canvas-existing",
				space: "sp",
				name: "RCA - Feed Pump",
			},
		]);
		mockResetCanvasShell.mockImplementation(async (_c, _cfg, id) => {
			resetCalls.push(id);
		});
		mockPopulateRcaCanvasFromReport.mockImplementation(async () => {
			resetHappenedBeforePopulate = resetCalls.length > 0;
			throw new Error("LLM layout failed");
		});

		const { result } = renderHook(
			() => useRcaCanvasExportViewModel(defaultParams()),
			{ wrapper }
		);

		act(() => result.current.startCreate());
		await waitFor(() => expect(result.current.isConflictDialogOpen).toBe(true));
		act(() => result.current.confirmOverwrite());
		await waitFor(() =>
			expect(mockPopulateRcaCanvasFromReport).toHaveBeenCalled()
		);
		await waitFor(() => expect(result.current.status).toBe("error"));

		expect(
			resetHappenedBeforePopulate,
			"existing canvas children were deleted (resetCanvasShell) before populate ran; populate then failed => content lost"
		).toBe(false);
		expect(resetCalls).toEqual([]);
	});

	it("calls buildInvestigationRcaCatalog directly and surfaces only populate warnings", async () => {
		const buildCatalogSpy = vi.fn(buildInvestigationRcaCatalog);
		mockPopulateRcaCanvasFromReport.mockResolvedValue({
			warnings: ["from-populate"],
			itemsPlaced: 1,
			nodesWritten: 1,
		});
		const customWrapper: ComponentType<{ children: ReactNode }> = ({
			children,
		}) => (
			<RcaCanvasExportViewModelContext.Provider
				value={{
					useCogniteSdk: vi.fn(() => createMockCogniteClient()),
					getCanvasConfig: () =>
						({ canvasInstanceContainerId: "instances" }) as CanvasConfig,
					createEmptyCanvas: mockCreateEmptyCanvas,
					findCanvasesByNamePrefix: mockFindCanvasesByNamePrefix,
					selectUniqueCanvasName: mockSelectUniqueCanvasName,
					uniqueCanvasName: mockUniqueCanvasName,
					resolveCanvasFusionLink: mockResolveCanvasFusionLink,
					resetCanvasShell: mockResetCanvasShell,
					populateRcaCanvasFromReport: mockPopulateRcaCanvasFromReport,
					buildInvestigationRcaCatalog: buildCatalogSpy,
				}}
			>
				{children}
			</RcaCanvasExportViewModelContext.Provider>
		);

		const { result } = renderHook(
			() => useRcaCanvasExportViewModel(defaultParams()),
			{ wrapper: customWrapper }
		);

		act(() => {
			result.current.startCreate();
		});

		await waitFor(() => {
			expect(result.current.status).toBe("success");
		});

		expect(buildCatalogSpy).toHaveBeenCalledTimes(1);
		expect(buildCatalogSpy).toHaveBeenCalledWith(startingPoint.asset, evidence);
		expect(result.current.populateWarnings).toEqual(["from-populate"]);
	});
});

function createMockPopup(): Window {
	const popup: Partial<Window> = {
		closed: false,
		opener: window,
		close: vi.fn(),
	};
	return popup as Window;
}
