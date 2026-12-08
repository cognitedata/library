import { act, renderHook, waitFor } from "@testing-library/react";
import type { ComponentType, ReactNode } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";
import type { AssetSummary } from "@/types/asset";
import type {
	StartingPointData,
	StartingPointNotification,
} from "@/types/startingPoint";
import {
	ChangeStartingPointViewModelContext,
	type ChangeStartingPointViewModelContextType,
	useChangeStartingPointViewModel,
} from "./useChangeStartingPointViewModel";

const initialStartingPoint: StartingPointData = {
	asset: {
		space: "cdf_cdm",
		externalId: "pump-1",
		name: "Pump",
		description: "Feed pump",
	},
	problemDescription: "High vibration",
	notification: {
		space: "cdf_idm",
		externalId: "notif-1",
		title: "Alarm",
		description: "Alarm details",
	},
};

describe(useChangeStartingPointViewModel.name, () => {
	let mockUseCogniteSdk: ReturnType<
		typeof vi.fn<ChangeStartingPointViewModelContextType["useCogniteSdk"]>
	>;
	let mockResolveAssetFromRef: ReturnType<
		typeof vi.fn<ChangeStartingPointViewModelContextType["resolveAssetFromRef"]>
	>;
	let wrapper: ComponentType<{ children: ReactNode }>;

	beforeEach(() => {
		mockUseCogniteSdk = vi.fn(() => createMockCogniteClient());
		mockResolveAssetFromRef = vi.fn();
		const mockContext: ChangeStartingPointViewModelContextType = {
			useCogniteSdk: mockUseCogniteSdk,
			resolveAssetFromRef: mockResolveAssetFromRef,
		};
		wrapper = ({ children }) => (
			<ChangeStartingPointViewModelContext.Provider value={mockContext}>
				{children}
			</ChangeStartingPointViewModelContext.Provider>
		);
	});

	it("initializes from starting point data", () => {
		const onSave = vi.fn();
		const { result } = renderHook(
			() => useChangeStartingPointViewModel({ initialStartingPoint, onSave }),
			{ wrapper }
		);

		expect(mockUseCogniteSdk).toHaveBeenCalled();
		expect(result.current.resolvedAsset?.externalId).toBe("pump-1");
		expect(result.current.problemDescription).toBe("High vibration");
		expect(result.current.selectedNotification?.externalId).toBe("notif-1");
		expect(result.current.canSave).toBe(true);
	});

	it("saveChanges calls onSave with trimmed starting point", () => {
		const onSave = vi.fn();
		const { result } = renderHook(
			() => useChangeStartingPointViewModel({ initialStartingPoint, onSave }),
			{ wrapper }
		);

		act(() => {
			result.current.setProblemDescription("  Updated description  ");
		});

		act(() => {
			result.current.saveChanges();
		});

		expect(onSave).toHaveBeenCalledWith({
			asset: {
				...initialStartingPoint.asset,
				sourceId: undefined,
			},
			problemDescription: "Updated description",
			notification: initialStartingPoint.notification,
		});
	});

	it("resolves linked asset when notification with assetRef is selected", async () => {
		mockResolveAssetFromRef.mockResolvedValue({
			space: "cdf_cdm",
			externalId: "pump-linked",
			name: "Linked Pump",
			description: "From notification",
		});

		const onSave = vi.fn();
		const { result } = renderHook(
			() =>
				useChangeStartingPointViewModel({
					initialStartingPoint: {
						asset: initialStartingPoint.asset,
						problemDescription: "",
					},
					onSave,
				}),
			{ wrapper }
		);

		act(() => {
			result.current.handleSelectResult({
				kind: "notification",
				notification: {
					space: "cdf_idm",
					externalId: "notif-linked",
					title: "Alarm",
					description: "Details",
					assetRef: { space: "cdf_cdm", externalId: "pump-linked" },
				},
			});
		});

		await waitFor(() => {
			expect(result.current.resolvedAsset?.externalId).toBe("pump-linked");
		});
		expect(mockResolveAssetFromRef).toHaveBeenCalled();
		expect(result.current.problemDescription).toContain("Alarm");
	});

	it("clearAssetOnly removes asset but keeps notification", () => {
		const onSave = vi.fn();
		const { result } = renderHook(
			() => useChangeStartingPointViewModel({ initialStartingPoint, onSave }),
			{ wrapper }
		);

		act(() => {
			result.current.clearAssetOnly();
		});

		expect(result.current.resolvedAsset).toBeNull();
		expect(result.current.selectedNotification?.externalId).toBe("notif-1");
		expect(result.current.canSave).toBe(false);
	});

	it("clearSelection resets notification, asset, and description", () => {
		const onSave = vi.fn();
		const { result } = renderHook(
			() => useChangeStartingPointViewModel({ initialStartingPoint, onSave }),
			{ wrapper }
		);

		act(() => {
			result.current.clearSelection();
		});

		expect(result.current.resolvedAsset).toBeNull();
		expect(result.current.selectedNotification).toBeNull();
		expect(result.current.problemDescription).toBe("");
		expect(result.current.showUnifiedSearch).toBe(true);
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
		const initialAsset: AssetSummary = { ...lateAsset, externalId: "init" };

		const { result } = renderHook(
			() =>
				useChangeStartingPointViewModel({
					initialStartingPoint: {
						asset: initialAsset,
						problemDescription: "x",
					},
					onSave: vi.fn(),
				}),
			{ wrapper }
		);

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
});

function createDeferredAsset() {
	let resolve: (asset: AssetSummary) => void = () => undefined;
	const promise = new Promise<AssetSummary>((res) => {
		resolve = res;
	});
	return { promise, resolve };
}
