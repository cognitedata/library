import { act, renderHook } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";

import { useConfirmIfInvestigationProgress } from "@/hooks/useConfirmIfInvestigationProgress";
import { useNavigation } from "@/hooks/useNavigation";
import { createEmptyParsedEvidence } from "@/services/dataRetrievalTypes";
import { createMockNavigation } from "@/test/createMockNavigation";

// Provides controllable navigation state for hook unit test
vi.mock("@/hooks/useNavigation");

const mockUseNavigation = vi.mocked(useNavigation);

describe(useConfirmIfInvestigationProgress.name, () => {
	beforeEach(() => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeSessionKey: null,
				investigationEvidenceCache: {},
				rcaCache: {},
			})
		);
	});

	it("runs the action directly when there is no investigation progress", () => {
		const onAction = vi.fn();
		const { result } = renderHook(() =>
			useConfirmIfInvestigationProgress(onAction)
		);

		act(() => {
			result.current.trigger();
		});

		expect(onAction).toHaveBeenCalledOnce();
		expect(result.current.confirmOpen).toBe(false);
	});

	it("asks for confirmation when investigation progress exists and runs action on confirm", () => {
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				activeSessionKey: "session-1",
				investigationEvidenceCache: {
					"session-1": createEmptyParsedEvidence(),
				},
				rcaCache: {},
			})
		);
		const onAction = vi.fn();
		const { result } = renderHook(() =>
			useConfirmIfInvestigationProgress(onAction)
		);

		act(() => {
			result.current.trigger();
		});

		expect(onAction).not.toHaveBeenCalled();
		expect(result.current.confirmOpen).toBe(true);

		act(() => {
			result.current.confirm();
		});

		expect(result.current.confirmOpen).toBe(false);
		expect(onAction).toHaveBeenCalledOnce();
	});
});
