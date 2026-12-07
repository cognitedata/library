import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { type RefObject, useEffect } from "react";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { EvidencePreviewProvider } from "@/contexts/EvidencePreviewProvider";
import {
	type EvidencePreviewTarget,
	useEvidencePreview,
} from "@/hooks/useEvidencePreview";
import { RcaEvidencePanel } from "./RcaEvidencePanel";

// Stubs child preview content component to isolate panel unit test
vi.mock("@/components/evidence/EvidencePreviewContent", () => ({
	EvidencePreviewContent: () => <div>Preview body</div>,
}));

// Module-level helper boundary; provides deterministic Fusion URLs in unit test
vi.mock("@/utils/evidenceFusionUrl", () => ({
	getEvidencePreviewFusionUrl: vi.fn(() => null),
}));

const defaultProps = {
	width: 360,
	resizeRef: { current: null } satisfies RefObject<HTMLButtonElement | null>,
	startResize: vi.fn(),
	onResizeBy: vi.fn(),
	isResizing: false,
	onClose: vi.fn(),
};

function OpenPreviewOnMount({ target }: { target: EvidencePreviewTarget }) {
	const { openPreview } = useEvidencePreview();
	useEffect(() => {
		openPreview(target);
	}, [openPreview, target]);
	return null;
}

function renderPanel(previewTarget?: EvidencePreviewTarget) {
	return render(
		<EvidencePreviewProvider>
			{previewTarget && <OpenPreviewOnMount target={previewTarget} />}
			<RcaEvidencePanel {...defaultProps} />
		</EvidencePreviewProvider>
	);
}

describe(RcaEvidencePanel.name, () => {
	beforeEach(() => {
		vi.clearAllMocks();
	});

	it("renders nothing when no preview is selected", () => {
		const { container } = render(
			<EvidencePreviewProvider>
				<RcaEvidencePanel {...defaultProps} />
			</EvidencePreviewProvider>
		);

		expect(container).toBeEmptyDOMElement();
	});

	it("shows only the selected preview without evidence tabs", () => {
		renderPanel({
			kind: "file",
			ref: { space: "sp_files", externalId: "file-1", name: "Pump manual" },
		});

		expect(screen.getByLabelText("Evidence preview")).toBeInTheDocument();
		expect(screen.getByText("Pump manual")).toBeInTheDocument();
		expect(screen.getByText("Preview body")).toBeInTheDocument();
		expect(screen.queryByTestId("evidence-tab-bar")).not.toBeInTheDocument();
	});

	it("calls onClose when the close button is clicked", async () => {
		const user = userEvent.setup();
		const onClose = vi.fn();

		render(
			<EvidencePreviewProvider>
				<OpenPreviewOnMount
					target={{
						kind: "file",
						ref: {
							space: "sp_files",
							externalId: "file-1",
							name: "Pump manual",
						},
					}}
				/>
				<RcaEvidencePanel {...defaultProps} onClose={onClose} />
			</EvidencePreviewProvider>
		);

		await user.click(screen.getByRole("button", { name: "Close preview" }));
		expect(onClose).toHaveBeenCalledTimes(1);
	});
});
