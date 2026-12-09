import { render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { SafeMarkdown } from "@/components/common/SafeMarkdown";

describe("SafeMarkdown", () => {
	it("renders markdown as elements", () => {
		render(<SafeMarkdown markdown={"# Title\n\n**bold** text"} />);
		expect(screen.getByRole("heading", { name: "Title" })).toBeTruthy();
		expect(screen.getByText("bold").tagName).toBe("STRONG");
	});

	it("does not render scripts, event handlers or raw HTML", () => {
		const { container } = render(
			<SafeMarkdown
				markdown={
					'<script>alert(1)</script><img src="x" onerror="alert(1)">\n\nsafe'
				}
			/>
		);
		expect(container.querySelector("script, img, iframe")).toBeNull();
		expect(container.innerHTML).not.toMatch(/onerror/i);
		expect(screen.getByText("safe")).toBeTruthy();
	});

	it("applies className to the wrapper", () => {
		const { container } = render(
			<SafeMarkdown markdown="hi" className="prose" />
		);
		expect(container.firstElementChild?.className).toBe("prose");
	});
});
