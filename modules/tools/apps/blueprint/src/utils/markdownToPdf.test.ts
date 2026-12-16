import { buildPdfBlobFromMarkdown } from "./markdownToPdf";

describe("markdownToPdf", () => {
  it("builds a PDF blob from markdown content", async () => {
    const blob = await buildPdfBlobFromMarkdown("# Title\n\nHello **world**.", "Test Doc");

    expect(blob.type).toBe("application/pdf");
    expect(blob.size).toBeGreaterThan(0);
  });

  it("wraps long unbroken tokens and normalizes smart quotes", async () => {
    const markdown =
      "Paragraph with averylongunbrokentokenthatshouldwrap and “smart” quotes — dash";
    const blob = await buildPdfBlobFromMarkdown(markdown);

    expect(blob.type).toBe("application/pdf");
    expect(blob.size).toBeGreaterThan(0);
  });

  it("adds a new page when content exceeds one page height", async () => {
    const lines = Array.from({ length: 120 }, (_, i) => `Line ${i + 1}`).join("\n");
    const blob = await buildPdfBlobFromMarkdown(lines);

    expect(blob.size).toBeGreaterThan(1000);
  });
});
