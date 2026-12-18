import { useCogniteSdk } from "@cognite/app-sdk/react";
import { QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";

import {
	problemDescription,
	removedEvidence,
	sampleEvidence,
	selectedAsset,
	sessionKey,
} from "@/__mocks__/investigation";
import { NavigationProvider } from "@/contexts/NavigationProvider";
import { useAgentAvailability } from "@/hooks/useAgentAvailability";
import { useEvidenceRetrieval } from "@/hooks/useEvidenceRetrieval";
import { useNavigation } from "@/hooks/useNavigation";
import { DataRetrieval } from "@/pages/DataRetrieval";
import type { ParsedEvidence } from "@/services/dataRetrievalTypes";
import { createMockCogniteClient } from "@/test/createMockCogniteClient";
import { createMockNavigation } from "@/test/createMockNavigation";
import { createTestQueryClient } from "@/test/createTestQueryClient";
import { mockQueryResult } from "@/test/mockQueryResult";

import "@/test/mockStreamingText";

// Isolates page unit test from real evidence retrieval agent calls
vi.mock("@/hooks/useEvidenceRetrieval");
// Isolates page unit test from real agent availability network checks
vi.mock("@/hooks/useAgentAvailability");
// Provides controllable navigation state for page unit test
vi.mock("@/hooks/useNavigation");
// Provides controllable investigation session key for page unit test
// Isolates page unit test from real CDF evidence enrichment calls
vi.mock("@/services/enrichEvidence", () => ({
	enrichEvidence: vi.fn(async (_sdk, evidence: ParsedEvidence) => evidence),
}));

const mockUseEvidenceRetrieval = vi.mocked(useEvidenceRetrieval);
const mockUseAgentAvailability = vi.mocked(useAgentAvailability);
const mockUseNavigation = vi.mocked(useNavigation);
const mockUseCogniteSdk = vi.mocked(useCogniteSdk);

type RetrievalReturn = ReturnType<typeof useEvidenceRetrieval>;
type AvailabilityReturn = ReturnType<typeof useAgentAvailability>;

function renderPage() {
	return render(
		<QueryClientProvider client={createTestQueryClient()}>
			<NavigationProvider>
				<DataRetrieval />
			</NavigationProvider>
		</QueryClientProvider>
	);
}

function mockInvestigationNavigation(
	overrides: Parameters<typeof createMockNavigation>[0] = {}
) {
	mockUseNavigation.mockReturnValue(
		createMockNavigation({
			activeFlow: "investigation",
			selectedAsset,
			problemDescription,
			activeSessionKey: sessionKey,
			investigationEvidenceCache: { [sessionKey]: sampleEvidence },
			...overrides,
		})
	);
}

function mockRetrieval(
	overrides: Partial<RetrievalReturn> & {
		status?: "success" | "pending" | "error";
	} = {}
) {
	const { isLoading = false, error = null, status, ...rest } = overrides;
	const data =
		"data" in overrides
			? overrides.data
			: { evidence: sampleEvidence, conversation: [] };
	const resolvedStatus =
		status ?? (error ? "error" : isLoading ? "pending" : "success");
	const query = mockQueryResult(data, {
		status: resolvedStatus,
		isLoading,
		error,
	});
	mockUseEvidenceRetrieval.mockReturnValue({
		...query,
		...rest,
	} as RetrievalReturn);
}

describe("DataRetrieval", () => {
	beforeEach(() => {
		mockUseCogniteSdk.mockReturnValue(createMockCogniteClient());
		mockUseAgentAvailability.mockReturnValue(
			mockQueryResult({ ok: true, issues: [] }) as AvailabilityReturn
		);
	});

	it.each([
		{
			label: "no active investigation",
			setup: () => {
				mockUseNavigation.mockReturnValue(
					createMockNavigation({ activeFlow: null, selectedAsset: null })
				);
				mockRetrieval({ data: undefined });
			},
			expected: /start an investigation/i,
		},
		{
			label: "loading",
			setup: () => {
				mockInvestigationNavigation({
					investigationEvidenceCache: {},
					loadEvidenceFromStore: vi.fn(async () => false),
				});
				mockRetrieval({ data: undefined, isLoading: true });
			},
			expected: /running data retrieval agent/i,
		},
		{
			label: "retrieval error",
			setup: () => {
				mockInvestigationNavigation({ investigationEvidenceCache: {} });
				mockRetrieval({
					data: undefined,
					error: new Error("Agent unavailable"),
				});
			},
			expected: /evidence retrieval failed/i,
		},
		{
			label: "agent availability error",
			setup: () => {
				mockInvestigationNavigation({
					investigationEvidenceCache: {},
					loadEvidenceFromStore: vi.fn(async () => false),
				});
				mockUseAgentAvailability.mockReturnValue(
					mockQueryResult({
						ok: false,
						issues: [{ kind: "request", message: "Agent lookup failed: 401" }],
					}) as AvailabilityReturn
				);
				mockRetrieval({ data: undefined });
			},
			expected: /cannot run data retrieval agent/i,
		},
		{
			label: "incomplete retrieval",
			setup: () => {
				mockInvestigationNavigation({
					investigationEvidenceCache: {},
					loadEvidenceFromStore: vi.fn(async () => false),
				});
				mockRetrieval({ data: undefined });
			},
			expected: /evidence retrieval did not complete/i,
		},
	])("renders status view for $label", async ({ setup, expected }) => {
		setup();
		renderPage();

		await waitFor(() => {
			expect(screen.getByText(expected)).toBeInTheDocument();
		});
		expect(screen.queryByTestId("evidence-tab-bar")).not.toBeInTheDocument();
	});

	it("places continue in the header and evidence type tabs with counts", async () => {
		const beginRcaAnalysis = vi.fn();
		mockInvestigationNavigation({ beginRcaAnalysis });
		mockRetrieval();

		renderPage();

		expect(
			screen.queryByRole("heading", { name: "Data retrieval" })
		).not.toBeInTheDocument();
		expect(screen.getByText("Pump 001")).toBeInTheDocument();
		expect(screen.getByText("pump-001")).toBeInTheDocument();
		expect(screen.getByText("Problem description")).toBeInTheDocument();
		expect(screen.getByText(/Leak detected/)).toBeInTheDocument();

		const continueButton = await waitFor(() =>
			screen.getByRole("button", { name: /continue to rca analysis/i })
		);
		await userEvent.click(continueButton);
		expect(beginRcaAnalysis).toHaveBeenCalledWith("run-fresh");
		expect(screen.getByTestId("evidence-tab-bar")).toBeInTheDocument();
		expect(screen.getByRole("tab", { name: /files/i })).toBeInTheDocument();
		expect(
			screen.getByRole("tab", { name: /time series/i })
		).toBeInTheDocument();
		expect(
			screen.getByRole("tab", { name: /related assets/i })
		).toBeInTheDocument();
	});

	it("shows the removed-evidence toggle scoped to the active tab", async () => {
		const user = userEvent.setup();
		const removedFromEvidence = {
			[sessionKey]: {
				...removedEvidence("files", "cdf_cdm:file-1"),
				timeSeries: ["cdf_cdm:ts-1"],
			},
		};
		mockInvestigationNavigation({
			removedFromEvidence,
			isEvidenceRemoved: vi.fn(
				(_key, kind, key) =>
					(kind === "files" && key === "cdf_cdm:file-1") ||
					(kind === "timeSeries" && key === "cdf_cdm:ts-1")
			),
		});
		mockRetrieval();

		renderPage();

		expect(screen.queryByText("Manual")).not.toBeInTheDocument();
		await user.click(screen.getByRole("button", { name: "Show all evidence" }));
		expect(screen.getByText("Manual")).toBeInTheDocument();
		expect(
			screen.getByRole("button", { name: "Show only included evidence" })
		).toBeInTheDocument();

		await user.click(screen.getByRole("tab", { name: /time series/i }));
		expect(screen.queryByText("Pressure")).not.toBeInTheDocument();
		await user.click(screen.getByRole("button", { name: "Show all evidence" }));
		expect(screen.getByText("Pressure")).toBeInTheDocument();

		await user.click(screen.getByRole("tab", { name: /files/i }));
		expect(
			screen.getByRole("button", { name: "Show only included evidence" })
		).toBeInTheDocument();
	});

	it("opens preview beside starting points without nesting it in the evidence panel", async () => {
		const user = userEvent.setup();
		mockInvestigationNavigation();
		mockRetrieval();

		renderPage();

		const layout = screen.getByTestId("data-retrieval-layout");
		const mainColumn = screen.getByTestId("data-retrieval-main-column");

		expect(screen.queryByLabelText("Evidence preview")).not.toBeInTheDocument();

		await user.click(screen.getByRole("button", { name: /^manual/i }));

		const preview = screen.getByLabelText("Evidence preview");
		expect(preview).toBeInTheDocument();
		expect(layout).toContainElement(preview);
		expect(mainColumn).not.toContainElement(preview);
		expect(screen.getByText("Pump 001")).toBeInTheDocument();
	});

	it("renders a level-1 heading and stacks the action bar below the small breakpoint", async () => {
		mockInvestigationNavigation();
		mockRetrieval();

		renderPage();

		expect(screen.getByRole("heading", { level: 1 })).toBeInTheDocument();
		const actionButton = await screen.findByRole("button", {
			name: /continue to rca analysis/i,
		});
		const actionBar = actionButton.closest(".flex-col");
		expect(actionBar).not.toBeNull();
		expect(actionBar).toHaveClass("sm:flex-row");
	});
});
