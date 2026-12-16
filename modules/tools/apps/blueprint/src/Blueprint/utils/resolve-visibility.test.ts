import type { AccessType } from "@/Blueprint/typings";
import { resolveVisibility, visibilityAccessFields } from "./resolve-visibility";

describe("resolve-visibility", () => {
  it("prefers visibility over legacy accessType", () => {
    expect(resolveVisibility({ visibility: "PUBLIC", accessType: "PRIVATE" })).toBe("PUBLIC");
  });

  it("falls back to accessType then PRIVATE", () => {
    expect(resolveVisibility({ accessType: "SHARED" as AccessType })).toBe("SHARED");
    expect(resolveVisibility({})).toBe("PRIVATE");
  });

  it("syncs visibility and accessType in visibilityAccessFields", () => {
    expect(visibilityAccessFields({ visibility: "PUBLIC" })).toEqual({
      visibility: "PUBLIC",
      accessType: "PUBLIC",
    });
  });
});
