import { describe, expect, it } from "vitest";
import { truncate } from "./truncate";

describe("truncate", () => {
  it("returns undefined for empty input", () => {
    expect(truncate()).toBeUndefined();
    expect(truncate("")).toBeUndefined();
  });

  it("truncates long strings with ellipsis", () => {
    expect(truncate("abcdefghij", 6)).toBe("abcde...");
    expect(truncate("short", 10)).toBe("short");
  });
});
