import { describe, expect, it } from "vitest";
import useConfig from "./useConfig";

describe("useConfig", () => {
  it("returns default config for unknown project", () => {
    expect(useConfig()).toEqual({
      docsUrl: "#",
      fileFilter: { mimeType: "application/pdf" },
    });
  });

  it("returns varenergi config for varenergi project", () => {
    expect(useConfig("varenergi")).toEqual({
      docsUrl: "#",
      fileFilter: {
        mimeType: "application/pdf",
        metadata: { DOCTYPE: "XB" },
      },
    });
  });
});
