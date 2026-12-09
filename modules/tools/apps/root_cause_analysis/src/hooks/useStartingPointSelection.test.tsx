import { act, renderHook, waitFor } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { useStartingPointSelection } from "@/hooks/useStartingPointSelection";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";
import type { AssetSummary } from "@/types/asset";
import type { StartingPointNotification } from "@/types/startingPoint";

describe(useStartingPointSelection.name, () => {
	it("selects an asset and enables submission when problem description is set", () => {
		const { result } = renderHook(() =>
			useStartingPointSelection({ sdk: createMockCogniteClient() })
		);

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

		expect(result.current.resolvedAsset?.externalId).toBe("pump-1");
		expect(result.current.showUnifiedSearch).toBe(false);
		expect(result.current.canSubmit).toBe(true);
	});

	it("selects a notification and resolves its linked asset", async () => {
		const resolveAssetFromRef = vi.fn().mockResolvedValue({
			space: "cdf_cdm",
			externalId: "pump-1",
			name: "Pump",
			description: "Feed pump",
		});

		const { result } = renderHook(() =>
			useStartingPointSelection({
				sdk: createMockCogniteClient(),
				resolveAssetFromRef,
			})
		);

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

		await waitFor(() => {
			expect(result.current.resolvedAsset?.externalId).toBe("pump-1");
		});
		expect(result.current.selectedNotification?.externalId).toBe("notif-1");
		expect(result.current.problemDescription).toContain("Alarm");
	});

	it("supports manual asset selection when notification has no linked asset", () => {
		const { result } = renderHook(() =>
			useStartingPointSelection({ sdk: createMockCogniteClient() })
		);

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
		expect(result.current.canSubmit).toBe(false);

		act(() => {
			result.current.handleManualAssetSelect({
				space: "cdf_cdm",
				externalId: "manual-pump",
				name: "Manual Pump",
				description: "",
			});
		});

		expect(result.current.needsManualAsset).toBe(false);
		expect(result.current.resolvedAsset?.externalId).toBe("manual-pump");
		expect(result.current.canSubmit).toBe(true);
	});

	it("ignores stale linked-asset resolution via request id after clearing selection", async () => {
		const deferred = createDeferredAsset();
		const resolveAssetFromRef = vi.fn().mockReturnValue(deferred.promise);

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

		const { result } = renderHook(() =>
			useStartingPointSelection({
				sdk: createMockCogniteClient(),
				resolveAssetFromRef,
			})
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

	it("ignores late linked-asset resolution after selecting another notification without linked asset", async () => {
		const deferred = createDeferredAsset();
		const resolveAssetFromRef = vi.fn().mockReturnValue(deferred.promise);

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

		const { result } = renderHook(() =>
			useStartingPointSelection({
				sdk: createMockCogniteClient(),
				resolveAssetFromRef,
			})
		);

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

	it("clearAssetOnly removes asset but keeps notification", () => {
		const { result } = renderHook(() =>
			useStartingPointSelection({
				initial: {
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
				},
				sdk: createMockCogniteClient(),
			})
		);

		act(() => {
			result.current.clearAssetOnly();
		});

		expect(result.current.resolvedAsset).toBeNull();
		expect(result.current.selectedNotification?.externalId).toBe("notif-1");
		expect(result.current.canSubmit).toBe(false);
	});
});

function createDeferredAsset() {
	let resolve: (asset: AssetSummary) => void = () => undefined;
	const promise = new Promise<AssetSummary>((res) => {
		resolve = res;
	});
	return { promise, resolve };
}
