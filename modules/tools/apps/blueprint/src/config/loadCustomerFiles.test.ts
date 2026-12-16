import { describe, expect, it } from "vitest";
import { loadCustomerConfigForTest } from "./loadCustomerConfig";
import {
  loadReportTemplate,
  parseVocabularyMarkdown,
  stripHtmlComments,
} from "./loadCustomerFiles";

describe("stripHtmlComments", () => {
  it("removes HTML comments and trims", () => {
    const input = "<!-- guidance -->\nHello\n<!-- more --> world ";
    expect(stripHtmlComments(input)).toBe("Hello\n world");
  });
});

describe("parseVocabularyMarkdown", () => {
  it("returns empty vocabulary for blank file without warning", () => {
    const vocab = parseVocabularyMarkdown("");
    expect(vocab).toEqual({ abbreviations: [], rankingHints: [], unitMap: [] });
  });

  it("returns empty vocabulary for guidance-only file with commented examples", () => {
    const raw = `<!-- guidance -->
## Abbreviations

<!-- Examples:
- WO — Work order
-->`;
    const vocab = parseVocabularyMarkdown(raw);
    expect(vocab).toEqual({ abbreviations: [], rankingHints: [], unitMap: [] });
  });

  it("parses abbreviations section", () => {
    const raw = `## Abbreviations

- WO — Work order linked to an asset
- Risk — Unmitigated risk score
`;
    const vocab = parseVocabularyMarkdown(raw);
    expect(vocab.abbreviations).toEqual([
      { term: "WO", definition: "Work order linked to an asset" },
      { term: "Risk", definition: "Unmitigated risk score" },
    ]);
    expect(vocab.rankingHints).toEqual([]);
    expect(vocab.unitMap).toEqual([]);
  });

  it("parses rankings and units sections", () => {
    const raw = `## Property rankings

- riskScore — higher is higher risk

## Units

- temperature → °C
`;
    const vocab = parseVocabularyMarkdown(raw);
    expect(vocab.rankingHints).toEqual([
      { property: "riskScore", ranking: "higher is higher risk" },
    ]);
    expect(vocab.unitMap).toEqual([{ property: "temperature", unit: "°C" }]);
  });

  it("ignores unknown section headers", () => {
    const vocab = parseVocabularyMarkdown("## Unknown\n\n- x — y\n");
    expect(vocab).toEqual({ abbreviations: [], rankingHints: [], unitMap: [] });
  });
});

describe("loadReportTemplate", () => {
  it("strips comments and preserves prose", () => {
    const raw = "<!-- intro -->\nGenerate a report.\n\n## Section\nBody.";
    expect(loadReportTemplate(raw)).toBe("Generate a report.\n\n## Section\nBody.");
  });

  it("trims leading and trailing whitespace after comment removal", () => {
    const raw = "  <!-- intro -->  \n\n  Generate a report.  \n";
    expect(loadReportTemplate(raw)).toBe("Generate a report.");
  });

  it("returns content unchanged when no comments", () => {
    const raw = "Plain prompt text.";
    expect(loadReportTemplate(raw)).toBe("Plain prompt text.");
  });
});

describe("loadCustomerConfigForTest", () => {
  it("resolves files by path key", () => {
    const loaded = loadCustomerConfigForTest(
      {
        vocabularyFile: "customer/vocabulary.md",
        reportTemplateFile: "customer/report-template.md",
      },
      {
        "customer/vocabulary.md": "## Abbreviations\n\n- WO — Work order",
        "customer/report-template.md": "<!-- x -->Report body",
      }
    );
    expect(loaded.vocabulary.abbreviations).toHaveLength(1);
    expect(loaded.reportTemplate).toBe("Report body");
  });
});
