import { createMockCogniteClient } from "@/test-utils/mockClient";
import { describe, expect, it } from "vitest";
import { BLUEPRINT_QUERY_STALE_TIME, requireBlueprintService, requireSdk } from "./queryUtils";

describe("queryUtils", () => {
  it("BLUEPRINT_QUERY_STALE_TIME is five minutes", () => {
    expect(BLUEPRINT_QUERY_STALE_TIME).toBe(5 * 60 * 1000);
  });

  describe("requireSdk", () => {
    it("returns sdk when defined", () => {
      const sdk = createMockCogniteClient();
      expect(requireSdk(sdk)).toBe(sdk);
    });

    it("throws when undefined", () => {
      expect(() => requireSdk(undefined)).toThrow("SDK not available");
    });
  });

  describe("requireBlueprintService", () => {
    it("returns service when defined", () => {
      const svc = { load: () => Promise.resolve() };
      expect(requireBlueprintService(svc)).toBe(svc);
    });

    it("throws when null or undefined", () => {
      expect(() => requireBlueprintService(undefined)).toThrow("Blueprint service not available");
      expect(() => requireBlueprintService(null)).toThrow("Blueprint service not available");
    });
  });
});
