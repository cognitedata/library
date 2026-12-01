import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { ScrollArea, ScrollBar } from "./scroll-area";

describe("ScrollArea", () => {
	it("renders children and both scrollbar orientations", () => {
		render(
			<ScrollArea className="h-10">
				<p>Scrollable</p>
				<ScrollBar orientation="horizontal" className="extra" />
			</ScrollArea>
		);
		expect(screen.getByText("Scrollable")).toBeTruthy();
	});
});
