import { describe, expect, it } from "vitest";
import appJson from "../../app.json";

const ALLOWED_KEYS = new Set([
  "name",
  "description",
  "externalId",
  "versionTag",
  "infra",
  "deployments",
]);

const srcFiles = import.meta.glob<string>("/src/**/*.{ts,tsx}", {
  query: "?raw",
  import: "default",
  eager: true,
});

describe("app.json scope", () => {
  it("contains only identity and deploy keys (all runtime config lives on blueprint_config)", () => {
    const keys = Object.keys(appJson);
    const unexpected = keys.filter((k) => !ALLOWED_KEYS.has(k));
    expect(unexpected).toEqual([]);
  });

  it("is not imported by any non-test source file under src/", () => {
    const importers: string[] = [];
    for (const [filePath, content] of Object.entries(srcFiles)) {
      if (/\.(test|spec)\.(ts|tsx)$/.test(filePath)) continue;
      if (/from\s+["'][^"']*app\.json["']/.test(content)) {
        importers.push(filePath);
      }
    }
    expect(importers).toEqual([]);
  });
});
