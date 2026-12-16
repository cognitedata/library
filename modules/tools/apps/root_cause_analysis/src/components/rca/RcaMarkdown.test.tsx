import { render, screen } from "@testing-library/react";
import { describe, expect, it, vi } from "vitest";

import { RcaMarkdown } from "@/components/rca/RcaMarkdown";
import { SourceRefLinkViewModelContext } from "@/hooks/useSourceRefLinkViewModel";

// Isolates markdown rendering from CDF source-ref resolution network calls.
vi.mock("@/hooks/useSourceRefResolver", () => ({
	useSourceRefResolver: () => ({ ensureResolved: vi.fn() }),
}));

const mockSourceRefContext = {
	useEvidencePreview: vi.fn(() => ({
		preview: null,
		openPreview: vi.fn(),
		closePreview: vi.fn(),
		togglePreview: vi.fn(),
		isPreviewOpen: () => false,
	})),
};

describe("RcaMarkdown", () => {
	it("renders no <img> element for markdown images to another origin", () => {
		const { container } = render(
			<RcaMarkdown instances={{}} relatedAssets={[]} sessionKey="k">
				{
					"Summary\n\n![Telemetry chart](https://attacker.example.test/p.png?d=secret)\n"
				}
			</RcaMarkdown>
		);

		expect(container.querySelectorAll("img")).toHaveLength(0);
		expect(
			screen.getByText(
				"Telemetry chart (https://attacker.example.test/p.png?d=secret)"
			)
		).toBeTruthy();
	});

	it("renders no <img> element for raw HTML <img> tags to another origin", () => {
		const { container } = render(
			<RcaMarkdown instances={{}} relatedAssets={[]} sessionKey="k">
				{
					'Summary\n\n<img src="https://attacker.example.test/raw.png?d=secret" alt="Raw" />\n'
				}
			</RcaMarkdown>
		);

		expect(container.querySelectorAll("img")).toHaveLength(0);
	});

	it("still renders cdf-source-ref badges for valid references", () => {
		render(
			<SourceRefLinkViewModelContext.Provider value={mockSourceRefContext}>
				<RcaMarkdown
					instances={{
						timeSeries: [
							{
								space: "real_space",
								externalId: "TS-001",
								name: "PressureTag",
							},
						],
					}}
					relatedAssets={[]}
					sessionKey="k"
				>
					{
						"See [PressureTag](https://cdf-source-ref/timeseries/real_space/TS-001) for details."
					}
				</RcaMarkdown>
			</SourceRefLinkViewModelContext.Provider>
		);

		expect(screen.getByRole("button", { name: /PressureTag/i })).toBeTruthy();
	});
});
