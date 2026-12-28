import { act } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { createMockCogniteClient } from "@/test/createMockCogniteClient";
import { renderHookWithDeps } from "@/test/renderWithDeps";
import type { StartingPointData } from "@/types/startingPoint";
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
	let mockContext: ChangeStartingPointViewModelContextType;

	beforeEach(() => {
		mockUseCogniteSdk = vi.fn(() => createMockCogniteClient());
		mockContext = {
			useCogniteSdk: mockUseCogniteSdk,
			resolveAssetFromRef: vi.fn(),
		};
	});

	it("initializes from starting point data", () => {
		const onSave = vi.fn();
		const { result } = renderHookWithDeps(
			ChangeStartingPointViewModelContext,
			mockContext,
			() => useChangeStartingPointViewModel({ initialStartingPoint, onSave })
		);

		expect(mockUseCogniteSdk).toHaveBeenCalled();
		expect(result.current.resolvedAsset?.externalId).toBe("pump-1");
		expect(result.current.problemDescription).toBe("High vibration");
		expect(result.current.selectedNotification?.externalId).toBe("notif-1");
		expect(result.current.canSave).toBe(true);
	});

	it("saveChanges calls onSave with trimmed starting point", () => {
		const onSave = vi.fn();
		const { result } = renderHookWithDeps(
			ChangeStartingPointViewModelContext,
			mockContext,
			() => useChangeStartingPointViewModel({ initialStartingPoint, onSave })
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
});
