import { describe, expect, it } from "vitest";
import { classifyIntent } from "./blueprintAgentIntent";

describe("classifyIntent", () => {
  it("returns report for report-generation phrases", () => {
    expect(classifyIntent("Generate a report with risk summary")).toBe("report");
    expect(classifyIntent("Recommendations for this blueprint")).toBe("report");
  });

  it("returns default for read/eval and rule-management chat (no write preamble)", () => {
    expect(classifyIntent("Add up equipment with Risk = 2 and Likelihood = A")).toBe("default");
    expect(classifyIntent("Remove duplicates from the list")).toBe("default");
    expect(classifyIntent("Update me on operating limit violations last month")).toBe("default");
    expect(classifyIntent("Enable comparison between parallel trains")).toBe("default");
    expect(classifyIntent("Disable the Safety Risk rule group")).toBe("default");
    expect(classifyIntent("Assign corrosion rate to all asset shapes")).toBe("default");
  });

  it("never returns write", () => {
    for (const msg of [
      "create a rule group for corrosion",
      "toggle the bundle off",
      "add a new rule",
    ]) {
      expect(classifyIntent(msg)).not.toBe("write");
    }
  });
});
