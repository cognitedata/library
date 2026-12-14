import { describe, expect, it } from "vitest";

import { buildLabelCandidates } from "./timeseries-overlay.lib";

describe("buildLabelCandidates", () => {
  it("returns em dash when latest is missing", () => {
    expect(buildLabelCandidates(undefined)).toEqual(["—"]);
    expect(buildLabelCandidates(null)).toEqual(["—"]);
  });

  it("progressively shortens numeric labels", () => {
    const candidates = buildLabelCandidates({ value: 1_234_567.89 }, "psi");
    expect(candidates[0]).toBe("1234567.89 psi");
    expect(candidates).toContain("1234567.9 psi");
    expect(candidates).toContain("1234568 psi");
    expect(candidates).toContain("1.2M psi");
    expect(candidates[candidates.length - 1]).toBe("1M");
  });

  it("progressively shortens string labels without ellipsis", () => {
    const candidates = buildLabelCandidates({ value: "RUNNING_LONG_STATUS" }, "state");
    expect(candidates[0]).toBe("RUNNING_LONG_STATUS state");
    expect(candidates).toContain("RUNNING_LONG_STATUS");
    expect(candidates).toContain("RUNNING state");
    expect(candidates.some((c) => !c.includes("..."))).toBe(true);
  });
});
