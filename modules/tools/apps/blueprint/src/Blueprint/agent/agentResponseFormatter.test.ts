import { describe, expect, it } from "vitest";
import { cleanAgentResponse } from "./agentResponseFormatter";

describe("cleanAgentResponse", () => {
  it("returns empty input unchanged", () => {
    expect(cleanAgentResponse("")).toBe("");
  });

  it("removes equipment lines with Space/External ID metadata", () => {
    const raw =
      "Summary line\n\nD-301A — Space: not returned by tool, External ID: site:classic:5377425187183119\n\nDone.";
    const cleaned = cleanAgentResponse(raw);
    expect(cleaned).not.toContain("External ID");
    expect(cleaned).toContain("Summary line");
    expect(cleaned).toContain("Done.");
  });

  it("removes standalone Space metadata lines", () => {
    const raw = "Intro\nSpace: not returned by tool, External ID: site:asset:1\nOutro";
    expect(cleanAgentResponse(raw)).toBe("Intro\n\nOutro");
  });

  it("collapses excessive blank lines", () => {
    const raw = "A\n\n\n\nB";
    expect(cleanAgentResponse(raw)).toBe("A\n\nB");
  });
});
