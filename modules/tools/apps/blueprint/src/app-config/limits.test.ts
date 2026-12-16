import { installTestAppConfig } from "@/__mocks__/app-config";
import { beforeEach, describe, expect, it } from "vitest";
import { getLimits } from "./limits";

describe("getLimits", () => {
  beforeEach(() => {
    installTestAppConfig();
  });

  it("returns the limits section from the installed config node", () => {
    const limits = getLimits();
    expect(limits.agentQueryDefaultLimit).toBe(10);
    expect(limits.upsertBatchSize).toBe(200);
    expect(limits.relationContainsAnyMax).toBe(100);
    expect(limits.dmsLeafConcurrency).toBe(3);
    expect(limits.dmsRetryMax).toBe(5);
    expect(limits.dmsRetryBaseMs).toBe(400);
  });

  it("reflects updated limits when a new config is installed", () => {
    const base = getLimits();
    installTestAppConfig({
      limits: {
        ...base,
        upsertBatchSize: 500,
        relationContainsAnyMax: 50,
      },
    });
    expect(getLimits().upsertBatchSize).toBe(500);
    expect(getLimits().relationContainsAnyMax).toBe(50);
  });
});
