import { describe, expect, it } from "vitest";
import fixture from "../__mocks__/app-config.fixture.json";
import { AppConfigError } from "./errors";
import { parseConfigNode } from "./validate";

function cloneFixture(): Record<string, unknown> {
  return structuredClone(fixture) as Record<string, unknown>;
}

describe("parseConfigNode", () => {
  it("accepts the shipped fixture", () => {
    const parsed = parseConfigNode(cloneFixture());
    expect(parsed.schemaVersion).toBe(1);
    expect(parsed.app.externalId).toBe("blueprint");
    expect(parsed.dataModel.views.asset.externalId).toBe("CogniteAsset");
    expect(parsed.limits.relationContainsAnyMax).toBe(100);
  });

  it("rejects an unsupported schemaVersion", () => {
    const raw = cloneFixture();
    raw.schemaVersion = 99;
    expect(() => parseConfigNode(raw)).toThrow(AppConfigError);
    try {
      parseConfigNode(raw);
    } catch (err) {
      expect(err).toBeInstanceOf(AppConfigError);
      expect((err as AppConfigError).issues.some((i) => i.includes("unsupported version"))).toBe(
        true
      );
    }
  });

  it("reports all problems when multiple sections are missing or invalid", () => {
    const raw = cloneFixture();
    raw.app = undefined;
    raw.fusion = undefined;
    (raw.dataModel as Record<string, unknown>).views = {
      asset: { space: "", externalId: "" },
    };
    (raw.limits as Record<string, unknown>).upsertBatchSize = 1001;
    (raw.limits as Record<string, unknown>).relationContainsAnyMax = 101;
    (raw.limits as Record<string, unknown>).dmsLeafConcurrency = 0;

    let caught: AppConfigError | undefined;
    try {
      parseConfigNode(raw);
    } catch (err) {
      caught = err as AppConfigError;
    }
    expect(caught).toBeInstanceOf(AppConfigError);
    expect(caught?.issues.length).toBeGreaterThanOrEqual(5);
    expect(caught?.issues.some((i) => i.includes("app"))).toBe(true);
    expect(caught?.issues.some((i) => i.includes("fusion"))).toBe(true);
    expect(caught?.issues.some((i) => i.includes("upsertBatchSize"))).toBe(true);
    expect(caught?.issues.some((i) => i.includes("relationContainsAnyMax"))).toBe(true);
    expect(caught?.issues.some((i) => i.includes("dmsLeafConcurrency"))).toBe(true);
  });

  it("rejects non-integer limits", () => {
    const raw = cloneFixture();
    (raw.limits as Record<string, unknown>).searchResultLimit = 12.5;
    expect(() => parseConfigNode(raw)).toThrow(AppConfigError);
  });
});
