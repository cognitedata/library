import { Theme } from "./theme";

describe("theme", () => {
  it("exports annotation color tokens", () => {
    expect(Theme.annotationAsset).toContain("rgba");
    expect(Theme.annotationFileFill).toContain("rgba");
    expect(Theme.annotationFileStroke).toContain("rgba");
  });
});
