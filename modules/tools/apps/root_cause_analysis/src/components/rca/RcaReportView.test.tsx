import { fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { EvidencePreviewProvider } from "@/contexts/EvidencePreviewProvider";
import { NavigationProvider } from "@/contexts/NavigationProvider";
import { RcaReportView, type RcaReportViewProps } from "./RcaReportView";

describe("RcaReportView", () => {
	const baseProps: RcaReportViewProps = {
		rcaText: "## Root Cause\nBearing wear detected.",
		isCauseMapOpen: true,
		onOpenCauseMap: vi.fn(),
		conversation: undefined,
		canAskAtlas: false,
		isAskAtlasOpening: false,
		askAtlasReady: false,
		askAtlasError: null,
		onAskAtlas: vi.fn(),
		onRetry: vi.fn(),
		sourceRefInstances: {},
		relatedAssets: [],
		sessionKey: "session-1",
	};

	const renderView = (overrides: Partial<typeof baseProps> = {}) =>
		render(
			<NavigationProvider>
				<EvidencePreviewProvider>
					<RcaReportView {...baseProps} {...overrides} />
				</EvidencePreviewProvider>
			</NavigationProvider>
		);

	it("renders the RCA markdown content and re-run button", () => {
		const onRetry = vi.fn();
		renderView({ onRetry });

		expect(screen.getByTestId("rca-report-scroll-region")).toBeInTheDocument();
		expect(screen.getByText("Bearing wear detected.")).toBeInTheDocument();

		fireEvent.click(screen.getByRole("button", { name: /re-run analysis/i }));
		expect(onRetry).toHaveBeenCalledTimes(1);
	});

	it("shows the Cause map details button only when the sidebar is closed", () => {
		const onOpenCauseMap = vi.fn();
		renderView({ isCauseMapOpen: false, onOpenCauseMap });

		const openButton = screen.getByRole("button", {
			name: /cause map details/i,
		});
		fireEvent.click(openButton);
		expect(onOpenCauseMap).toHaveBeenCalledTimes(1);
	});

	it("renders Ask Atlas button when enabled and triggers onAskAtlas", () => {
		const onAskAtlas = vi.fn();
		renderView({
			canAskAtlas: true,
			askAtlasReady: true,
			onAskAtlas,
		});

		const askButton = screen.getByRole("button", { name: /ask atlas/i });
		expect(askButton).not.toBeDisabled();
		fireEvent.click(askButton);
		expect(onAskAtlas).toHaveBeenCalledTimes(1);
	});

	it("renders askAtlasError alert when present", () => {
		renderView({ askAtlasError: new Error("Atlas unavailable") });

		expect(screen.getByRole("alert")).toHaveTextContent("Atlas unavailable");
	});

	it("renders empty state when rcaText is missing", () => {
		renderView({ rcaText: undefined });

		expect(
			screen.getByText("No analysis results available.")
		).toBeInTheDocument();
		expect(
			screen.queryByRole("button", { name: /re-run analysis/i })
		).not.toBeInTheDocument();
	});
});
