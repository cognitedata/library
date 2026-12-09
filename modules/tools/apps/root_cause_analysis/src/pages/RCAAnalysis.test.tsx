import { QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { beforeEach, describe, expect, it, vi } from "vitest";

import {
	problemDescription,
	selectedAsset,
	sessionKey,
} from "@/__mocks__/investigation";
import { useAskAtlasPaia } from "@/hooks/useAskAtlasPaia";
import { useNavigation } from "@/hooks/useNavigation";
import { useRCAAgent } from "@/hooks/useRCAAgent";
import { RCAAnalysis } from "@/pages/RCAAnalysis";
import { createEmptyParsedEvidence } from "@/services/dataRetrievalTypes";
import {
	resetCauseMap,
	restoreCauseMapSnapshots,
} from "@/stores/causeMapStore";
import { createMockNavigation } from "@/test/createMockNavigation";
import { createTestQueryClient } from "@/test/createTestQueryClient";

import "@/test/mockStreamingText";

// Isolates page unit test from real RCA agent network calls
vi.mock("@/hooks/useRCAAgent");
// Isolates page unit test from real Atlas/PAIA network calls
vi.mock("@/hooks/useAskAtlasPaia");
// Enables spying on cause map store hooks while preserving real implementation
vi.mock("@/hooks/useCauseMapStore", async (importOriginal) => importOriginal());
// Provides controllable navigation state for page unit test
vi.mock("@/hooks/useNavigation");
// Provides controllable investigation session key for page unit test
const mockUseRCAAgent = vi.mocked(useRCAAgent);
const mockUseAskAtlasPaia = vi.mocked(useAskAtlasPaia);
const mockUseNavigation = vi.mocked(useNavigation);
function setup({
	nav = {},
	agent = {},
	atlas = {},
}: {
	nav?: Parameters<typeof createMockNavigation>[0];
	agent?: Partial<ReturnType<typeof useRCAAgent>>;
	atlas?: Partial<ReturnType<typeof useAskAtlasPaia>>;
} = {}) {
	mockUseNavigation.mockReturnValue(
		createMockNavigation({
			selectedAsset,
			problemDescription,
			activeSessionKey: sessionKey,
			currentPage: "analysis-rca",
			investigationEvidenceCache: {
				[sessionKey]: createEmptyParsedEvidence(),
			},
			fetchStoredSession: vi.fn(async () => null),
			loadRcaFromStore: vi.fn(async () => false),
			clearRcaLayerFromStore: vi.fn(async () => undefined),
			rcaEntryMode: null,
			clearRcaEntryMode: vi.fn(),
			rcaCache: {},
			...nav,
		})
	);
	mockUseRCAAgent.mockReturnValue({
		rcaText: "# Executive Summary\n\nPump bearing wear identified.",
		conversation: null,
		isLoading: false,
		progressMessage: null,
		error: null,
		retry: vi.fn(),
		rcaAgentRunning: false,
		...agent,
	});
	mockUseAskAtlasPaia.mockReturnValue({
		canAskAtlas: false,
		isOpening: false,
		error: null,
		openAskAtlas: vi.fn(async () => undefined),
		clearError: vi.fn(),
		...atlas,
	});
	return render(
		<QueryClientProvider client={createTestQueryClient()}>
			<RCAAnalysis />
		</QueryClientProvider>
	);
}

describe("RCAAnalysis", () => {
	beforeEach(() => {
		resetCauseMap();
	});

	it("prompts user to run data retrieval when evidence is not cached", async () => {
		const loadEvidenceFromStore = vi.fn(async () => false);
		setup({
			nav: { investigationEvidenceCache: {}, loadEvidenceFromStore },
			agent: { rcaText: null },
		});

		await waitFor(() => {
			expect(loadEvidenceFromStore).toHaveBeenCalled();
		});
		expect(screen.getByText(/no evidence corpus cached/i)).toBeInTheDocument();
	});

	it("shows loading progress while the RCA agent runs", () => {
		setup({
			agent: {
				rcaText: null,
				isLoading: true,
				progressMessage: "Classifying root causes…",
				rcaAgentRunning: true,
			},
		});

		expect(screen.getByText("Classifying root causes…")).toBeInTheDocument();
	});

	it("shows retry UI when the RCA agent fails", async () => {
		const retry = vi.fn();
		const user = userEvent.setup();
		setup({
			nav: { activeFlow: "investigation" },
			agent: {
				rcaText: null,
				error: new Error("Agent unavailable"),
				retry,
			},
		});

		expect(screen.getByText("Agent unavailable")).toBeInTheDocument();
		await user.click(screen.getByRole("button", { name: /retry/i }));
		expect(retry).toHaveBeenCalled();
	});

	it("renders the RCA draft as markdown", () => {
		setup();

		expect(
			screen.getByRole("heading", { level: 1, name: "Executive Summary" })
		).toBeInTheDocument();
		expect(
			screen.getByText("Pump bearing wear identified.")
		).toBeInTheDocument();
		expect(screen.getByTestId("rca-report-scroll-region")).toHaveClass(
			"overflow-y-auto"
		);
	});

	it("calls openAskAtlas when Ask Atlas is clicked", async () => {
		const user = userEvent.setup();
		const openAskAtlas = vi.fn(async () => undefined);
		setup({ atlas: { canAskAtlas: true, openAskAtlas } });

		await user.click(screen.getByRole("button", { name: /ask atlas/i }));

		expect(openAskAtlas).toHaveBeenCalledWith({
			sessionKey,
			rcaText: "# Executive Summary\n\nPump bearing wear identified.",
		});
	});

	it("does not show an evidence preview panel until a source ref is selected", async () => {
		const user = userEvent.setup();
		const tsSpace = "sp_ts";
		const tsExternalId = "ts-1";
		const tsName = "PI-PRESSURE";
		const tsHref = `https://cdf-source-ref/timeseries/${encodeURIComponent(tsSpace)}/${encodeURIComponent(tsExternalId)}`;

		setup({
			nav: {
				investigationEvidenceCache: {
					[sessionKey]: {
						...createEmptyParsedEvidence(),
						timeSeries: [
							{ space: tsSpace, externalId: tsExternalId, name: tsName },
						],
					},
				},
			},
			agent: {
				rcaText: `# Executive Summary\n\nSee [${tsName}](${tsHref}) for pressure data.`,
			},
		});

		expect(screen.queryByLabelText("Evidence preview")).not.toBeInTheDocument();

		await user.click(screen.getByRole("button", { name: tsName }));
		expect(screen.getByLabelText("Evidence preview")).toBeInTheDocument();

		await user.click(screen.getByRole("button", { name: "Close preview" }));
		expect(screen.queryByLabelText("Evidence preview")).not.toBeInTheDocument();
	});

	it("can reopen the cause map sidebar after closing it", async () => {
		const user = userEvent.setup();
		setup();

		const header = screen
			.getByRole("heading", { name: "ISO 14224 Cause Map" })
			.closest("header");
		expect(header).not.toBeNull();
		await user.click(within(header as HTMLElement).getByRole("button"));
		expect(screen.queryByText(/no cause map data/i)).not.toBeInTheDocument();

		await user.click(
			screen.getByRole("button", { name: /cause map details/i })
		);
		expect(screen.getByText(/no cause map data/i)).toBeInTheDocument();
	});

	it("renders restored cause map levels from inspection snapshot", () => {
		restoreCauseMapSnapshots({
			[sessionKey]: [
				{
					name: "Equipment Class",
					selectedKey: "pump",
					evaluations: [
						{
							key: "pump",
							label: "Centrifugal pump",
							relevant: true,
							reason: "Asset type",
						},
					],
				},
			],
		});

		setup({
			nav: { rcaCache: { [sessionKey]: "# Saved RCA" } },
			agent: { rcaText: "# Saved RCA" },
		});

		expect(screen.getByText("Centrifugal pump")).toBeInTheDocument();
	});
});
