import { fireEvent, render, screen } from "@testing-library/react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import type { EvidencePreviewTarget } from "@/hooks/useEvidencePreview";
import { getEvidencePreviewFusionUrl } from "@/utils/evidenceFusionUrl";
import { EvidencePreviewChrome } from "./EvidencePreviewChrome";

// Stubs child preview content to isolate chrome header and layout behavior
vi.mock("@/components/evidence/EvidencePreviewContent", () => ({
	EvidencePreviewContent: ({ preview }: { preview: EvidencePreviewTarget }) => (
		<div data-testid="preview-content">{preview.ref.externalId}</div>
	),
}));

// Provides deterministic Fusion URLs without depending on runtime app config
vi.mock("@/utils/evidenceFusionUrl", () => ({
	getEvidencePreviewFusionUrl: vi.fn(),
}));

const mockGetFusionUrl = vi.mocked(getEvidencePreviewFusionUrl);

describe(EvidencePreviewChrome.name, () => {
	beforeEach(() => {
		mockGetFusionUrl.mockReturnValue("https://fusion.test/resource/1");
	});

	it("renders title, metadata, description, Fusion link, and preview content", () => {
		const preview: EvidencePreviewTarget = {
			kind: "file",
			ref: {
				space: "cdf_cdm",
				externalId: "file-42",
				name: "Pump Inspection Report",
				description: "  Annual vibration inspection summary  ",
			},
		};

		render(<EvidencePreviewChrome preview={preview} onClose={vi.fn()} />);

		expect(screen.getByText("Pump Inspection Report")).toBeInTheDocument();
		expect(screen.getByText("file · cdf_cdm:file-42")).toBeInTheDocument();
		expect(
			screen.getByText("Annual vibration inspection summary")
		).toBeInTheDocument();
		expect(
			screen.getByRole("link", { name: /open in cognite fusion/i })
		).toHaveAttribute("href", "https://fusion.test/resource/1");
		expect(screen.getByTestId("preview-content")).toHaveTextContent("file-42");
	});

	it("hides description when it matches the title or is blank", () => {
		const sameAsTitle: EvidencePreviewTarget = {
			kind: "notification",
			ref: {
				space: "cdf_cdm",
				externalId: "notif-1",
				name: "Bearing Overheat",
				description: "Bearing Overheat",
			},
		};

		const { rerender } = render(
			<EvidencePreviewChrome preview={sameAsTitle} onClose={vi.fn()} />
		);

		expect(screen.getAllByText("Bearing Overheat")).toHaveLength(1);

		rerender(
			<EvidencePreviewChrome
				preview={{
					kind: "notification",
					ref: {
						space: "cdf_cdm",
						externalId: "notif-2",
						name: "Seal Leak",
						description: "   ",
					},
				}}
				onClose={vi.fn()}
			/>
		);

		expect(screen.getByText("Seal Leak")).toBeInTheDocument();
		expect(
			screen.getByText("notification · cdf_cdm:notif-2")
		).toBeInTheDocument();
	});

	it("hides the Fusion link when getEvidencePreviewFusionUrl returns null", () => {
		mockGetFusionUrl.mockReturnValue(null);
		const preview: EvidencePreviewTarget = {
			kind: "workOrder",
			ref: { space: "cdf_cdm", externalId: "wo-9", name: "WO-9" },
		};

		render(<EvidencePreviewChrome preview={preview} onClose={vi.fn()} />);

		expect(
			screen.queryByRole("link", { name: /open in cognite fusion/i })
		).not.toBeInTheDocument();
	});

	it("invokes onClose when the close button is clicked", () => {
		const onClose = vi.fn();
		const preview: EvidencePreviewTarget = {
			kind: "file",
			ref: { space: "cdf_cdm", externalId: "file-1", name: "Manual" },
		};

		render(<EvidencePreviewChrome preview={preview} onClose={onClose} />);

		fireEvent.click(screen.getByRole("button", { name: "Close preview" }));
		expect(onClose).toHaveBeenCalledTimes(1);
	});

	it("uses flex overflow-hidden layout for file previews and overflow-y-auto for non-file previews", () => {
		const filePreview: EvidencePreviewTarget = {
			kind: "file",
			ref: { space: "cdf_cdm", externalId: "file-1", name: "Manual" },
		};
		const notificationPreview: EvidencePreviewTarget = {
			kind: "notification",
			ref: { space: "cdf_cdm", externalId: "notif-1", name: "Alert" },
		};

		const { container, rerender } = render(
			<EvidencePreviewChrome
				preview={filePreview}
				onClose={vi.fn()}
				className="custom-chrome"
			/>
		);

		const root = container.firstElementChild;
		expect(root).toHaveClass(
			"flex",
			"flex-col",
			"overflow-hidden",
			"custom-chrome"
		);
		expect(root).not.toHaveClass("overflow-y-auto");

		rerender(
			<EvidencePreviewChrome
				preview={notificationPreview}
				onClose={vi.fn()}
				className="custom-chrome"
			/>
		);

		expect(root).toHaveClass("overflow-y-auto", "custom-chrome");
		expect(root).not.toHaveClass("overflow-hidden");
	});
});
