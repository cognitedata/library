import { describe, expect, it } from "vitest";
import { renderPromptLines, renderPromptTemplate } from "./prompt-template";

describe(renderPromptTemplate.name, () => {
	it("fills every occurrence of a token", () => {
		expect(
			renderPromptTemplate("<<a_1>> and <<a_1>> and <<b>>", {
				a_1: "1",
				b: "2",
			})
		).toBe("1 and 1 and 2");
	});

	it("leaves unknown tokens alone", () => {
		expect(renderPromptTemplate("<<a>> <<missing>>", { a: "1" })).toBe(
			"1 <<missing>>"
		);
	});

	it("does not treat object prototype keys as values", () => {
		expect(renderPromptTemplate("<<toString>>", {})).toBe("<<toString>>");
	});
});

describe(renderPromptLines.name, () => {
	it("drops blank lines and lines whose tokens are all empty", () => {
		expect(renderPromptLines("a\n\n<<x>>\nb <<y>>", { x: "", y: "1" })).toBe(
			"a\nb 1"
		);
	});

	it("keeps newlines and blank lines inside a token value", () => {
		expect(renderPromptLines("a\n<<x>>\nb", { x: "1\n\n2" })).toBe(
			"a\n1\n\n2\nb"
		);
	});
});
