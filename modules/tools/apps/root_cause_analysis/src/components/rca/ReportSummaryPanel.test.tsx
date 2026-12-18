import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";

import { ReportSummaryPanel } from "./ReportSummaryPanel";

describe("ReportSummaryPanel", () => {
	const baseAsset = {
		name: "Pump P-101",
		sourceId: "SRC-101",
		space: "plant_space",
		externalId: "pump-101",
		description: "Main feed pump",
	};

	it("renders title, generated timestamp, problem statement, and asset details", () => {
		render(
			<ReportSummaryPanel
				title="RCA Investigation Report"
				generatedAt="December 7, 2026"
				problemDescription="Bearing temperature spike"
				asset={baseAsset}
			/>
		);

		expect(
			screen.getByRole("heading", {
				level: 1,
				name: "RCA Investigation Report",
			})
		).toBeInTheDocument();
		expect(screen.getByText("Generated December 7, 2026")).toBeInTheDocument();
		expect(screen.getByText("Bearing temperature spike")).toBeInTheDocument();
		expect(screen.getByText("Pump P-101")).toBeInTheDocument();
		expect(screen.getByText("Source ID: SRC-101")).toBeInTheDocument();
		expect(screen.getByText("plant_space:pump-101")).toBeInTheDocument();
		expect(screen.getByText("Main feed pump")).toBeInTheDocument();
	});

	it("renders an em dash when problem description is blank", () => {
		render(
			<ReportSummaryPanel
				title="Report"
				generatedAt="Today"
				problemDescription="   "
				asset={{
					name: "Pump P-101",
					space: "plant_space",
					externalId: "pump-101",
				}}
			/>
		);

		expect(screen.getByText("—")).toBeInTheDocument();
		expect(screen.queryByText(/Source ID:/)).not.toBeInTheDocument();
	});

	it("renders notification details when provided", () => {
		render(
			<ReportSummaryPanel
				title="Report"
				generatedAt="Today"
				problemDescription="Vibration"
				asset={baseAsset}
				notification={{
					space: "notif_space",
					externalId: "notif-42",
					title: "High vibration alarm",
					description: "Exceeded 8 mm/s",
					dueDate: "2026-12-10",
				}}
			/>
		);

		expect(screen.getByText("Notification")).toBeInTheDocument();
		expect(screen.getByText("High vibration alarm")).toBeInTheDocument();
		expect(screen.getByText("Exceeded 8 mm/s")).toBeInTheDocument();
		expect(screen.getByText("Date: 2026-12-10")).toBeInTheDocument();
		expect(screen.getByText("notif_space:notif-42")).toBeInTheDocument();
	});

	it("falls back to notification externalId when notification title is missing", () => {
		render(
			<ReportSummaryPanel
				title="Report"
				generatedAt="Today"
				problemDescription="Vibration"
				asset={baseAsset}
				notification={{
					space: "notif_space",
					externalId: "notif-99",
					title: "",
					description: "",
				}}
			/>
		);

		expect(screen.getByText("notif-99")).toBeInTheDocument();
	});
});
