import { render, screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { describe, expect, it, vi } from "vitest";

import {
	EvidenceIncludeControl,
	ShowRemovedEvidenceControl,
} from "@/components/evidence/EvidenceCurationControls";
import type { InstanceRef } from "@/services/dataRetrievalTypes";

const items: InstanceRef[] = [
	{ space: "cdf_cdm", externalId: "ts-1", name: "Pressure" },
	{ space: "cdf_cdm", externalId: "ts-2", name: "Temperature" },
];

describe(EvidenceIncludeControl.name, () => {
	it("shows indeterminate state and selected count when partially removed", () => {
		render(
			<EvidenceIncludeControl
				label="Time series"
				items={items}
				cacheKey="session-1"
				kind="timeSeries"
				isEvidenceRemoved={(_cacheKey, _kind, key) => key === "cdf_cdm:ts-1"}
				includeAll
				showCount
				onToggle={vi.fn()}
			/>
		);

		const checkbox = screen.getByRole("checkbox", {
			name: "Include all Time series in RCA",
		});
		expect(checkbox).not.toBeChecked();
		expect(checkbox).toHaveProperty("indeterminate", true);
		expect(screen.getByText("1/2")).toBeInTheDocument();
	});

	it("calls onToggle with the new checked state when clicked", async () => {
		const user = userEvent.setup();
		const onToggle = vi.fn();

		render(
			<EvidenceIncludeControl
				label="Manuals"
				items={items}
				cacheKey="session-1"
				kind="files"
				isEvidenceRemoved={() => false}
				onToggle={onToggle}
			/>
		);

		await user.click(
			screen.getByRole("checkbox", { name: "Include Manuals in RCA" })
		);
		expect(onToggle).toHaveBeenCalledWith(false);
	});
});

describe(ShowRemovedEvidenceControl.name, () => {
	it("toggles between showing all evidence and only included evidence", async () => {
		const user = userEvent.setup();
		const onChange = vi.fn();

		const { rerender } = render(
			<ShowRemovedEvidenceControl showRemoved={false} onChange={onChange} />
		);

		await user.click(screen.getByRole("button", { name: "Show all evidence" }));
		expect(onChange).toHaveBeenCalledWith(true);

		rerender(<ShowRemovedEvidenceControl showRemoved onChange={onChange} />);

		await user.click(
			screen.getByRole("button", { name: "Show only included evidence" })
		);
		expect(onChange).toHaveBeenCalledWith(false);
	});
});
