import { act, waitFor } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { createMockCogniteClient } from "@/test/createMockCogniteClient";
import { createMockNavigation } from "@/test/createMockNavigation";
import { renderHookWithDeps } from "@/test/renderWithDeps";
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
	let mockContext: IncidentIntakeViewModelContextType;

	beforeEach(() => {
		mockStartInvestigationFlow =
			vi.fn<
				ReturnType<typeof createMockNavigation>["startInvestigationFlow"]
			>();
		mockResolveAssetFromRef = vi.fn();
		mockContext = {
			useNavigation: vi.fn(() =>
				createMockNavigation({
					startInvestigationFlow: mockStartInvestigationFlow,
				})
			),
			useCogniteSdk: vi.fn(() => createMockCogniteClient()),
			resolveAssetFromRef: mockResolveAssetFromRef,
		};
	});

	it("starts investigation with asset and optional notification", async () => {
		mockResolveAssetFromRef.mockResolvedValue({
			space: "cdf_cdm",
			externalId: "pump-1",
			name: "Pump",
			description: "Feed pump",
		});

		const { result } = renderHookWithDeps(
			IncidentIntakeViewModelContext,
			mockContext,
			() => useIncidentIntakeViewModel()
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
});
