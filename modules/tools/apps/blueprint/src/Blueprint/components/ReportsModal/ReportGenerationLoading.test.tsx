import { describe, expect, it } from "vitest";
import { inferReportGenerationStep } from "./ReportGenerationLoading";

describe("inferReportGenerationStep", () => {
  it("returns null for empty progress", () => {
    expect(inferReportGenerationStep(null)).toBeNull();
    expect(inferReportGenerationStep("")).toBeNull();
    expect(inferReportGenerationStep("   ")).toBeNull();
  });

  it("maps thinking / agent to step 0", () => {
    expect(inferReportGenerationStep("Agent thinking")).toBe(0);
    expect(inferReportGenerationStep("Connecting to stream")).toBe(0);
  });

  it("maps data / blueprint / tools to step 1", () => {
    expect(inferReportGenerationStep("Calling get_blueprint_report_data")).toBe(1);
    expect(inferReportGenerationStep("Fetching blueprint instances")).toBe(1);
    expect(inferReportGenerationStep("Querying DMS for shapes")).toBe(1);
  });

  it("maps risk / rules / analysis to step 2", () => {
    expect(inferReportGenerationStep("Analyzing rules and risks")).toBe(2);
    expect(inferReportGenerationStep("Reading comment threads")).toBe(2);
  });

  it("maps markdown / response to step 3", () => {
    expect(inferReportGenerationStep("Generating markdown report")).toBe(3);
    expect(inferReportGenerationStep("Writing final response")).toBe(3);
  });

  it("uses first matching phase from the ordered checks (later phases win when multiple match)", () => {
    // Implementation checks step 3 before 2 before 1 before 0
    expect(inferReportGenerationStep("Analyzing markdown output")).toBe(3);
  });
});
