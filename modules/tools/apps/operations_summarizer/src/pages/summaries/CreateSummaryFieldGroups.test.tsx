import { render, screen } from "@testing-library/react";
import { beforeAll, describe, expect, it, vi } from "vitest";
import { DEFAULT_NODE_PROPERTIES } from "@/__mocks__/defaultNodeProperties";
import { parseAppConfig, setAppConfig } from "@/config/appConfig";
import { CreateSummaryFieldGroups } from "./CreateSummaryFieldGroups";

beforeAll(() => {
	setAppConfig(parseAppConfig(DEFAULT_NODE_PROPERTIES));
});

describe("CreateSummaryFieldGroups (C15, C23)", () => {
	const baseProps = {
		startDate: "2026-01-15",
		endDate: "2026-01-15",
		onStartDateChange: vi.fn(),
		onEndDateChange: vi.fn(),
		enabledDataTypes: [
			"assets",
			"files",
			"work_orders",
			"time_series",
			"equipment",
		],
		summaryContents: {
			assets: true,
			files: true,
			work_orders: true,
			time_series: true,
			equipment: true,
		},
		onToggleContent: vi.fn(),
		daysSelected: 1,
		isGenerating: false,
		hasSelectedAgent: true,
		selectedCount: 5,
		onCancel: vi.fn(),
		onGenerate: vi.fn(),
	};

	it("overrides muted foreground on tinted bg-muted/30 bar to a >=4.5:1 contrast token (C23)", () => {
		const { container } = render(<CreateSummaryFieldGroups {...baseProps} />);
		const bar = container.firstElementChild;
		expect(bar).not.toBeNull();
		expect(bar?.className).toContain("text-foreground/80");
	});

	it("shows 1d badge and enables Generate for a single-day range (C15)", () => {
		render(<CreateSummaryFieldGroups {...baseProps} daysSelected={1} />);
		expect(screen.getByText("1d")).toBeInTheDocument();
		expect(
			screen.getByRole("button", { name: /generate \(5\)/i })
		).toBeEnabled();
	});
});
