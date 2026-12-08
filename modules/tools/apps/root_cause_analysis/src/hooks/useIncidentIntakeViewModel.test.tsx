import { act, renderHook, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { createMockCogniteClient } from "@/test/createMockCogniteClient";
import { createMockNavigation } from "@/test/createMockNavigation";
import type { AssetSummary } from "@/types/asset";
import type { StartingPointNotification } from "@/types/startingPoint";
import {
	IncidentIntakeViewModelContext,
	type IncidentIntakeViewModelContextType,
	useIncidentIntakeViewModel,
} from "./useIncidentIntakeViewModel";

describe(useIncidentIntakeViewModel.name, () => {
	let mockStartInvestigationFlow: ReturnType<
		typeof vi.fn<
			ReturnType<typeof createMockNavigation>["startInvestigationFlow"]
		>
	>;
	let mockResolveAssetFromRef: ReturnType<
		typeof vi.fn<IncidentIntakeViewModelContextType["resolveAssetFromRef"]>
	>;
	let wrapper: ComponentType<{ children: ReactNode }>;

	beforeEach(() => {
		mockStartInvestigationFlow =
			vi.fn<
				ReturnType<typeof createMockNavigation>["startInvestigationFlow"]
			>();
		mockResolveAssetFromRef = vi.fn();
		const mockContext: IncidentIntakeViewModelContextType = {
			useNavigation: vi.fn(() =>
				createMockNavigation({
					startInvestigationFlow: mockStartInvestigationFlow,
				})
			),
			useCogniteSdk: vi.fn(() => createMockCogniteClient()),
			resolveAssetFromRef: mockResolveAssetFromRef,
		};
		wrapper = ({ children }) => (
			<IncidentIntakeViewModelContext.Provider value={mockContext}>
				{children}
			</IncidentIntakeViewModelContext.Provider>
		);
	});

	it("selecting an asset enables start when problem description is set", () => {
		const { result } = renderHook(() => useIncidentIntakeViewModel(), {
			wrapper,
		});

		act(() => {
			result.current.handleSelectResult({
				kind: "asset",
				asset: {
					space: "cdf_cdm",
					externalId: "pump-1",
					name: "Pump",
					description: "Feed pump",
				},
			});
			result.current.setProblemDescription("High vibration");
		});

		expect(result.current.canStart).toBe(true);
		expect(result.current.showUnifiedSearch).toBe(false);
	});

	it("selecting a notification without linked asset requires manual asset selection", () => {
		const { result } = renderHook(() => useIncidentIntakeViewModel(), {
			wrapper,
		});

		act(() => {
			result.current.handleSelectResult({
				kind: "notification",
				notification: {
					space: "cdf_idm",
					externalId: "notif-1",
					title: "Alarm",
					description: "Alarm details",
				},
			});
		});

		expect(result.current.needsManualAsset).toBe(true);
		expect(result.current.canStart).toBe(false);
	});

	it("starts investigation with asset and optional notification", async () => {
		mockResolveAssetFromRef.mockResolvedValue({
			space: "cdf_cdm",
			externalId: "pump-1",
			name: "Pump",
			description: "Feed pump",
		});

		const { result } = renderHook(() => useIncidentIntakeViewModel(), {
			wrapper,
		});

		act(() => {
			result.current.handleSelectResult({
				kind: "notification",
				notification: {
					space: "cdf_idm",
					externalId: "notif-1",
					title: "Alarm",
					description: "Alarm details",
					assetRef: { space: "cdf_cdm", externalId: "pump-1" },
				},
			});
		});

		await waitFor(() =>
			expect(result.current.resolvedAsset?.externalId).toBe("pump-1")
		);

		act(() => {
			result.current.setProblemDescription("High vibration");
		});

		act(() => {
			result.current.startInvestigation();
		});

		expect(mockStartInvestigationFlow).toHaveBeenCalledWith({
			startingPoint: {
				asset: {
					space: "cdf_cdm",
					externalId: "pump-1",
					name: "Pump",
					description: "Feed pump",
					sourceId: undefined,
				},
				problemDescription: "High vibration",
				notification: expect.objectContaining({ externalId: "notif-1" }),
			},
		});
	});

	it("ignores late linked-asset resolution after clearing selection", async () => {
		const deferred = createDeferredAsset();
		mockResolveAssetFromRef.mockReturnValue(deferred.promise);

		const notification: StartingPointNotification = {
			space: "s",
			externalId: "n1",
			title: "Alarm",
			description: "Alarm details",
			assetRef: { space: "s", externalId: "late-asset" },
		};
		const lateAsset: AssetSummary = {
			space: "s",
			externalId: "late-asset",
			name: "Late",
			description: "",
		};

		const { result } = renderHook(() => useIncidentIntakeViewModel(), {
			wrapper,
		});

		act(() => {
			result.current.handleSelectResult({ kind: "notification", notification });
		});
		act(() => {
			result.current.clearSelection();
		});
		await act(async () => {
			deferred.resolve(lateAsset);
			await deferred.promise;
		});

		expect(result.current.selectedNotification).toBeNull();
		expect(result.current.resolvedAsset).toBeNull();
	});

	it("ignores late linked-asset resolution after selecting another notification without linked asset", async () => {
		const deferred = createDeferredAsset();
		mockResolveAssetFromRef.mockReturnValue(deferred.promise);

		const notificationA: StartingPointNotification = {
			space: "s",
			externalId: "n1",
			title: "Alarm",
			description: "Alarm details",
			assetRef: { space: "s", externalId: "late-asset" },
		};
		const notificationB: StartingPointNotification = {
			space: "s",
			externalId: "n2",
			title: "Other",
			description: "Other details",
		};
		const lateAsset: AssetSummary = {
			space: "s",
			externalId: "late-asset",
			name: "Late",
			description: "",
		};

		const { result } = renderHook(() => useIncidentIntakeViewModel(), {
			wrapper,
		});

		act(() => {
			result.current.handleSelectResult({
				kind: "notification",
				notification: notificationA,
			});
		});
		act(() => {
			result.current.handleSelectResult({
				kind: "notification",
				notification: notificationB,
			});
		});
		await act(async () => {
			deferred.resolve(lateAsset);
			await deferred.promise;
		});

		expect(result.current.selectedNotification?.externalId).toBe("n2");
		expect(result.current.resolvedAsset).toBeNull();
		expect(result.current.needsManualAsset).toBe(true);
	});
});

function createDeferredAsset() {
	let resolve: (asset: AssetSummary) => void = () => undefined;
	const promise = new Promise<AssetSummary>((res) => {
		resolve = res;
	});
	return { promise, resolve };
}
