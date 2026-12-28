import { QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import { StartRCAButton } from "@/components/investigation/StartRCAButton";
import { useNavigation } from "@/hooks/useNavigation";
import { buildInvestigationSessionKey } from "@/services/investigationSessionKey";
import {
	INVESTIGATION_SESSION_SCHEMA_VERSION,
	type InvestigationSessionRecord,
} from "@/services/investigationSessionStore";
import { createMockNavigation } from "@/test/createMockNavigation";
import { createTestQueryClient } from "@/test/createTestQueryClient";
import { defined } from "@/test/defined";

// Provides controllable navigation state for button unit test
vi.mock("@/hooks/useNavigation");
// Provides controllable investigation session key for button unit test
const mockUseNavigation = vi.mocked(useNavigation);
const selectedAsset = {
	space: "cdf_cdm",
	externalId: "pump-1",
	name: "Pump 1",
};
const problemDescription = "High vibration";
const sessionKey = defined(
	buildInvestigationSessionKey({
		assetSpace: selectedAsset.space,
		assetExternalId: selectedAsset.externalId,
		problemDescription,
	})
);

function createStoredSessionWithRca(): InvestigationSessionRecord {
	return {
		key: sessionKey,
		schemaVersion: INVESTIGATION_SESSION_SCHEMA_VERSION,
		meta: {
			assetSpace: selectedAsset.space,
			assetExternalId: selectedAsset.externalId,
			problemDescription,
			assetName: selectedAsset.name,
			savedAt: "2026-07-01T12:00:00.000Z",
			lastAccessedAt: "2026-07-01T12:00:00.000Z",
		},
		rca: {
			completedAt: "2026-07-01T12:00:00.000Z",
			text: "# Draft",
			causeMapLevels: [],
		},
	};
}

describe("StartRCAButton", () => {
	it("starts fresh RCA analysis when no cache exists", async () => {
		const beginRcaAnalysis = vi.fn();
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				selectedAsset,
				problemDescription,
				activeSessionKey: sessionKey,
				beginRcaAnalysis,
				fetchStoredSession: vi.fn(async () => null),
			})
		);
		render(
			<QueryClientProvider client={createTestQueryClient()}>
				<StartRCAButton />
			</QueryClientProvider>
		);

		const continueButton = await waitFor(() =>
			screen.getByRole("button", { name: /continue to rca analysis/i })
		);
		await userEvent.click(continueButton);
		expect(beginRcaAnalysis).toHaveBeenCalledWith("run-fresh");
	});

	it("continues with cached RCA as the primary action when stored analysis exists", async () => {
		const beginRcaAnalysis = vi.fn();
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				selectedAsset,
				problemDescription,
				activeSessionKey: sessionKey,
				beginRcaAnalysis,
				fetchStoredSession: vi.fn(async () => createStoredSessionWithRca()),
			})
		);
		render(
			<QueryClientProvider client={createTestQueryClient()}>
				<StartRCAButton />
			</QueryClientProvider>
		);

		const continueButton = await waitFor(() =>
			screen.getByRole("button", { name: /continue to rca analysis/i })
		);
		await userEvent.click(continueButton);
		expect(beginRcaAnalysis).toHaveBeenCalledWith("use-cached");
	});

	it("offers re-run in the split menu when stored analysis exists", async () => {
		const beginRcaAnalysis = vi.fn();
		mockUseNavigation.mockReturnValue(
			createMockNavigation({
				selectedAsset,
				problemDescription,
				activeSessionKey: sessionKey,
				beginRcaAnalysis,
				fetchStoredSession: vi.fn(async () => createStoredSessionWithRca()),
			})
		);
		render(
			<QueryClientProvider client={createTestQueryClient()}>
				<StartRCAButton />
			</QueryClientProvider>
		);

		await waitFor(() => {
			expect(
				screen.getByRole("button", { name: "RCA analysis options" })
			).toBeInTheDocument();
		});
		await userEvent.click(
			screen.getByRole("button", { name: "RCA analysis options" })
		);
		await userEvent.click(
			screen.getByRole("menuitem", { name: /re-run rca analysis/i })
		);
		expect(beginRcaAnalysis).toHaveBeenCalledWith("run-fresh");
	});
});
