import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import { EvidenceRow } from "@/components/evidence/EvidenceRow";
import type { EvidencePreviewTarget } from "@/hooks/useEvidencePreview";

// Stubs child preview content component to isolate EvidenceRow unit test
vi.mock("@/components/evidence/EvidencePreviewContent", () => ({
	EvidencePreviewContent: () => <div data-testid="evidence-preview-content" />,
}));

const previewTarget: EvidencePreviewTarget = {
	kind: "timeSeries",
	ref: { space: "cdf_cdm", externalId: "ts-1", name: "Pressure" },
};

describe(EvidenceRow.name, () => {
	it("renders title, subtitle, description, and calls onSelect when clicked", async () => {
		const user = userEvent.setup();
		const onSelect = vi.fn();

		render(
			<ul>
				<EvidenceRow
					title="Pressure"
					subtitle="ts-1"
					description="Discharge pressure"
					icon={<span data-testid="row-icon" />}
					selected={false}
					removed={false}
					onSelect={onSelect}
					previewTarget={previewTarget}
				/>
			</ul>
		);

		expect(screen.getByText("Pressure")).toBeInTheDocument();
		expect(screen.getByText("ts-1")).toBeInTheDocument();
		expect(screen.getByText("Discharge pressure")).toBeInTheDocument();

		await user.click(screen.getByRole("button", { name: /pressure/i }));
		expect(onSelect).toHaveBeenCalledOnce();
	});

	it("renders inline preview and Fusion link when selected in inline layout", () => {
		render(
			<ul>
				<EvidenceRow
					title="Pressure"
					subtitle="ts-1"
					icon={<span />}
					selected
					removed={false}
					onSelect={vi.fn()}
					previewTarget={previewTarget}
					previewLayout="inline"
					fusionUrl="https://fusion.example.test/ts-1"
				/>
			</ul>
		);

		expect(screen.getByTestId("evidence-preview-content")).toBeInTheDocument();
		expect(
			screen.getByRole("link", { name: /open in cognite fusion/i })
		).toHaveAttribute("href", "https://fusion.example.test/ts-1");
	});

	it("renders remove button when active and restore button when removed", async () => {
		const user = userEvent.setup();
		const onRemove = vi.fn();
		const onRestore = vi.fn();

		const { rerender } = render(
			<ul>
				<EvidenceRow
					title="Pressure"
					subtitle="ts-1"
					icon={<span />}
					selected={false}
					removed={false}
					onSelect={vi.fn()}
					onRemove={onRemove}
					onRestore={onRestore}
					previewTarget={previewTarget}
				/>
			</ul>
		);

		await user.click(
			screen.getByRole("button", {
				name: "Remove Pressure from investigation",
			})
		);
		expect(onRemove).toHaveBeenCalledOnce();

		rerender(
			<ul>
				<EvidenceRow
					title="Pressure"
					subtitle="ts-1"
					icon={<span />}
					selected={false}
					removed
					onSelect={vi.fn()}
					onRemove={onRemove}
					onRestore={onRestore}
					previewTarget={previewTarget}
				/>
			</ul>
		);

		await user.click(
			screen.getByRole("button", { name: "Use in RCA: Pressure" })
		);
		expect(onRestore).toHaveBeenCalledOnce();
	});
});
