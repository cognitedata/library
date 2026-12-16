import {
  defaultBlueprintReportName,
  syncBlueprintReportTitleInMarkdown,
} from "@/Blueprint/reports/defaultBlueprintReportName";
import { describe, expect, it } from "vitest";

describe("syncBlueprintReportTitleInMarkdown", () => {
  it("replaces the first heading with the saved report name", () => {
    const markdown = [
      "# Blueprint Report: Untitled Blueprint",
      "---",
      "## 1) Blueprint Overview",
      "Overview text",
    ].join("\n");

    expect(syncBlueprintReportTitleInMarkdown(markdown, "Inspection report")).toBe(
      [
        "# Blueprint Report: Inspection report",
        "---",
        "## 1) Blueprint Overview",
        "Overview text",
      ].join("\n")
    );
  });

  it("prepends a title when markdown has no heading", () => {
    expect(syncBlueprintReportTitleInMarkdown("Body only", "Q1 review")).toBe(
      "# Blueprint Report: Q1 review\n\nBody only"
    );
  });

  it("returns markdown unchanged when report name is blank", () => {
    const markdown = "# Blueprint Report: Untitled Blueprint\n\nBody";
    expect(syncBlueprintReportTitleInMarkdown(markdown, "   ")).toBe(markdown);
  });
});

describe("defaultBlueprintReportName", () => {
  it("extracts the suffix from a blueprint report heading", () => {
    expect(
      defaultBlueprintReportName(
        "# Blueprint Report: Untitled Blueprint\n\n## 1) Blueprint Overview"
      )
    ).toBe("Untitled Blueprint");
  });

  it("falls back when blueprint report heading has no suffix", () => {
    expect(defaultBlueprintReportName("# Blueprint Report:\n\nBody")).toBe("Blueprint report");
  });

  it("skips empty headings and uses the next non-empty title", () => {
    expect(defaultBlueprintReportName("#\n# Real Title")).toBe("Real Title");
  });

  it("truncates very long non-report headings", () => {
    const longTitle = "A".repeat(130);
    const name = defaultBlueprintReportName(`# ${longTitle}`);
    expect(name.endsWith("…")).toBe(true);
    expect(name.length).toBe(118);
  });
});
