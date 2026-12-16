import { beforeEach, describe, expect, it } from "vitest";
import { copyRuleToggles, readRuleToggles, writeRuleToggles } from "./rule-toggle-storage";

const scope = (blueprintExternalId: string) => ({
  project: "p",
  userId: "u",
  blueprintExternalId,
});

describe("copyRuleToggles", () => {
  beforeEach(() => localStorage.clear());

  it("gives a copy the source's switches under the copy's ids", () => {
    writeRuleToggles(scope("src"), {
      groups: { "local-g": true, "lib-g": false },
      bundles: { "local-b": true },
      rules: { "local-r": false },
    });

    const stored = copyRuleToggles(scope("src"), scope("copy"), {
      groups: new Map([["local-g", "new-g"]]),
      bundles: new Map([["local-b", "new-b"]]),
      rules: new Map([["local-r", "new-r"]]),
    });

    expect(stored).toBe(true);
    expect(readRuleToggles(scope("copy"))).toMatchObject({
      groups: { "new-g": true, "lib-g": false },
      bundles: { "new-b": true },
      rules: { "new-r": false },
    });
  });

  it("stores nothing when the source has no stored switches", () => {
    const empty = { groups: new Map(), bundles: new Map(), rules: new Map() };
    expect(copyRuleToggles(scope("none"), scope("copy-2"), empty)).toBe(false);
    expect(readRuleToggles(scope("copy-2"))).toBeNull();
  });
});
