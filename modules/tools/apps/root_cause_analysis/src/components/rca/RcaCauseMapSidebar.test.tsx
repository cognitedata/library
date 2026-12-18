import { fireEvent, render, screen, within } from "@testing-library/react";
import { createRef } from "react";
import { describe, expect, it, vi } from "vitest";

import { RcaCauseMapSidebar } from "./RcaCauseMapSidebar";

describe("RcaCauseMapSidebar", () => {
	const baseProps = {
		width: 340,
		isLoading: false,
		showCachedRcaLoading: false,
		causeMapLevels: [],
		inspectionLevels: null,
		rcaAgentRunning: false,
		resizeRef: createRef<HTMLButtonElement>(),
		isResizing: false,
		onStartResize: vi.fn(),
		onResizeBy: vi.fn(),
		onClose: vi.fn(),
	};

	it("renders empty state when not loading and no inspection levels exist", () => {
		render(<RcaCauseMapSidebar {...baseProps} />);

		expect(screen.getByText("No cause map data.")).toBeInTheDocument();
		expect(
			screen.getByRole("button", { name: "Resize cause map" })
		).toBeInTheDocument();
	});

	it("calls onClose when the header close button is clicked", () => {
		const onClose = vi.fn();
		render(<RcaCauseMapSidebar {...baseProps} onClose={onClose} />);

		fireEvent.click(within(screen.getByRole("banner")).getByRole("button"));

		expect(onClose).toHaveBeenCalledTimes(1);
	});

	it("renders live cause map when loading", () => {
		render(
			<RcaCauseMapSidebar
				{...baseProps}
				isLoading
				rcaAgentRunning
				causeMapLevels={[
					{
						name: "Equipment Class",
						selectedKey: "pump",
						evaluations: [
							{
								key: "pump",
								label: "Centrifugal Pump",
								relevant: true,
								reason: "Matches asset type",
							},
						],
					},
				]}
			/>
		);

		expect(screen.queryByText("No cause map data.")).not.toBeInTheDocument();
		expect(screen.getByText("Centrifugal Pump")).toBeInTheDocument();
	});

	it("renders inspect cause map when inspectionLevels are provided", () => {
		render(
			<RcaCauseMapSidebar
				{...baseProps}
				inspectionLevels={[
					{
						name: "Equipment Class",
						selectedKey: "pump",
						evaluations: [
							{
								key: "pump",
								label: "Centrifugal Pump",
								relevant: true,
								reason: "Matches asset type",
							},
						],
					},
				]}
			/>
		);

		expect(screen.queryByText("No cause map data.")).not.toBeInTheDocument();
		expect(screen.getByText("Centrifugal Pump")).toBeInTheDocument();
	});
});
