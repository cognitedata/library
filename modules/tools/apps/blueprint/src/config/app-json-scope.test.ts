import { describe, expect, it } from "vitest";
import appJson from "../../app.json";

const ALLOWED_KEYS = new Set([
  "name",
  "description",
  "externalId",
  "versionTag",
  "infra",
  "deployments",
  "projectOverrides",
]);

describe("app.json scope", () => {
  it("contains only identity and deploy keys (all runtime config lives on blueprint_config)", () => {
    const keys = Object.keys(appJson);
    const unexpected = keys.filter((k) => !ALLOWED_KEYS.has(k));
    expect(unexpected).toEqual([]);
  });
});
