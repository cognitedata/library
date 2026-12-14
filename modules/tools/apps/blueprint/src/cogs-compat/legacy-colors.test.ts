import { describe, expect, it } from "vitest";

import { Colors } from "./legacy-colors";

describe("legacy Colors proxy", () => {
  it("returns color instances for known and unknown token keys", () => {
    expect(Colors["yellow-5"].hex()).toBe("#F7C431");
    expect(Colors["red-5"].hex()).toBe("#EF4444");
    expect(Colors["unknown-token"].hex()).toBe("#6E85FC");
  });

  it("maps shade tokens to distinct hues", () => {
    expect(Colors["red-3"].hex()).not.toBe(Colors["pink-5"].hex());
    expect(Colors["green-3"].hex()).not.toBe(Colors["green-5"].hex());
    expect(Colors["midblue-3"].hex()).not.toBe(Colors["midblue-5"].hex());
  });

  it("falls back for non-string property access", () => {
    expect(Colors[Symbol("x") as unknown as string].hex()).toBe("#6E85FC");
  });
});
