import { QueryClientProvider } from "@tanstack/react-query";
import { render, screen, waitFor } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { useEffect } from "react";
import { describe, expect, it } from "vitest";
import { NavigationProvider } from "@/contexts/NavigationProvider";
import { useNavigation } from "@/hooks/useNavigation";
import { createEmptyParsedEvidence } from "@/services/dataRetrievalTypes";
import { createTestQueryClient } from "@/test/createTestQueryClient";
import { AgentWorkflowBar } from "./AgentWorkflowBar";

const asset = { space: "cdf_cdm", externalId: "pump-1", name: "Pump 1" };

function SeedInvestigation({
	rcaText,
	page = "analysis-rca" as const,
}: {
	rcaText: string;
	page?: "analysis-rca" | "report-generation";
}) {
	const {
		startInvestigationFlow,
		setInvestigationEvidence,
		cacheRCA,
		navigate,
		activeSessionKey,
	} = useNavigation();

	useEffect(() => {
		startInvestigationFlow({
			startingPoint: {
				asset,
				problemDescription: "High vibration",
			},
		});
	}, [startInvestigationFlow]);

	useEffect(() => {
		if (!activeSessionKey) return;
		setInvestigationEvidence(activeSessionKey, createEmptyParsedEvidence());
		if (rcaText.trim()) {
			cacheRCA(activeSessionKey, rcaText);
		}
		navigate(page);
	}, [
		activeSessionKey,
		cacheRCA,
		navigate,
		page,
		rcaText,
		setInvestigationEvidence,
	]);

	return null;
}

function NavigationHarness({
	rcaText,
	initialPage,
}: {
	rcaText: string;
	initialPage: "analysis-rca" | "report-generation";
}) {
	const { navigate } = useNavigation();

	return (
		<>
			<SeedInvestigation rcaText={rcaText} page={initialPage} />
			<AgentWorkflowBar />
			<button type="button" onClick={() => navigate("analysis-rca")}>
				Go to RCA step
			</button>
			<button type="button" onClick={() => navigate("report-generation")}>
				Go to report step
			</button>
		</>
	);
}

describe(`${AgentWorkflowBar.name} integration`, () => {
	it("keeps report export enabled after visiting export and returning to RCA", async () => {
		const user = userEvent.setup();

		render(
			<QueryClientProvider client={createTestQueryClient()}>
				<NavigationProvider>
					<NavigationHarness
						rcaText="# RCA Evidence Summary"
						initialPage="report-generation"
					/>
				</NavigationProvider>
			</QueryClientProvider>
		);

		expect(
			await screen.findByRole("button", { name: /Report Export/i })
		).toBeEnabled();

		await user.click(screen.getByRole("button", { name: "Go to RCA step" }));

		await waitFor(() => {
			expect(
				screen.getByRole("button", { name: /RCA Analysis/i })
			).toHaveAttribute("aria-current", "step");
		});

		expect(
			screen.getByRole("button", { name: /Report Export/i })
		).toBeEnabled();
		expect(screen.getByTestId("workflow-progress")).toHaveStyle({
			width: "100%",
		});
	});
});
